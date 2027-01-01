/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Serialization;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// What the store knows about one force-plan target at read time (#3652): the proposed plan's forcing state, whether automatic
/// plan correction (APC) has a live recommendation on the query, and whether FORCE_LAST_GOOD_PLAN is on for the database. The
/// <c>query_store_stats</c> and <c>plan_correction</c> collectors write these. Without them an incident can list as eligible a
/// target the server's own <c>plan_correction</c> snapshot contraindicates.
/// <para>Read at read time and never persisted, since forcing and APC state move after the analysis. Each half carries its
/// snapshot's <c>collection_time</c> to show staleness.</para>
/// <para>Nullable means "not observed", never "false": <see cref="PlanIsForced"/> is null when the plan had no
/// <c>query_store_stats</c> row in the lookback (ordinary for a best plan that is not executing) and no forced-plan capture
/// covers it. Blockers fire only on observed values, and an absence is reported as a note.</para>
/// <para>#13012: where <see cref="ForcedPlansCapturedAtUtc"/> is set, "forced" comes from the database's newest
/// <c>query_store_forced_plans</c> capture, or from a <c>query_store_stats</c> row newer than it. Lite's read does not use its captures.</para>
/// <para>Serialized as <c>forcing_state</c>. snake_case by attribute, like <see cref="StructuredRemediation"/>, derived members
/// too (<c>is_empty</c>, <c>apc_is_on</c>, #7417): the MCP serializer has no naming policy.</para>
/// </summary>
public sealed record ForcePlanTargetState(
    /* ---- query_store_stats: the TARGET plan's newest row inside the lookback ---- */

    /// <summary>Whether the target plan was forced at its newest observation; null when there is none.</summary>
    [property: JsonPropertyName("plan_is_forced")] bool? PlanIsForced,

    /// <summary><c>plan_forcing_type</c> (<c>MANUAL</c> / <c>AUTO</c> / <c>NONE</c>) on that snapshot.
    /// AUTO is the automatic-plan-correction spelling and is what makes a forced plan APC's rather than
    /// an operator's.</summary>
    [property: JsonPropertyName("plan_forcing_type")] string? PlanForcingType,

    /// <summary><c>force_failure_count</c> on that snapshot — the same counter the Forced Plan Failing
    /// alert family (#2157, #3579) pages on.</summary>
    [property: JsonPropertyName("force_failure_count")] long? ForceFailureCount,

    /// <summary><c>last_force_failure_reason</c> on that snapshot; the collector stores the engine's
    /// <c>last_force_failure_reason_desc</c>, so <c>NONE</c> means no failure.</summary>
    [property: JsonPropertyName("last_force_failure_reason")] string? LastForceFailureReason,

    /// <summary>When <see cref="PlanIsForced"/> was observed: the <c>collection_time</c> of the row or the capture it comes from
    /// (naive UTC as stored).</summary>
    [property: JsonPropertyName("plan_observed_at")] DateTime? PlanObservedAtUtc,

    /* ---- query_store_stats: a DIFFERENT plan of the same query that is forced ---- */

    /// <summary>The newest forced plan of this query inside the lookback when it is NOT the target plan;
    /// null when the target is the forced one or nothing is forced. SQL Server permits one forced plan per
    /// query, so a manual force of the target would silently replace this one.</summary>
    [property: JsonPropertyName("other_forced_plan_id")] long? OtherForcedPlanId,

    /// <summary>That other plan's <c>plan_forcing_type</c> — AUTO means APC placed it.</summary>
    [property: JsonPropertyName("other_forced_plan_forcing_type")] string? OtherForcedPlanForcingType,

    [property: JsonPropertyName("other_forced_plan_observed_at")] DateTime? OtherForcedPlanObservedAtUtc,

    /* ---- plan_correction: the newest RECOMMENDATION row for (database, query_id) ---- */

    /// <summary><c>recommendation_state</c> — the engine's <c>Active</c> / <c>Verifying</c> /
    /// <c>Success</c> / <c>Reverted</c> / <c>Expired</c> (sys.dm_db_tuning_recommendations
    /// <c>state.currentValue</c>). Null when the query has no recommendation row in the lookback.</summary>
    [property: JsonPropertyName("apc_state")] string? ApcState,

    /// <summary><c>recommendation_state_reason</c>, the engine's <c>state.reason</c> (for example <c>ForcingFailed</c>,
    /// <c>SchemaChanged</c>, <c>VerificationAborted</c>, <c>LastGoodPlanForced</c>, <c>PlanForcedByUser</c>,
    /// <c>AutomaticTuningOptionDisabled</c>). Quoted into the blocker evidence verbatim, the engine's vocabulary.</summary>
    [property: JsonPropertyName("apc_state_reason")] string? ApcStateReason,

    /// <summary>The plan the engine judged regressed (<c>planForceDetails.regressedPlanId</c>).</summary>
    [property: JsonPropertyName("apc_regressed_plan_id")] long? ApcRegressedPlanId,

    /// <summary>The plan the engine recommended or forced (<c>planForceDetails.recommendedPlanId</c>,
    /// stored as <c>last_good_plan_id</c>). Compared against the target's plan to tell "APC is doing this
    /// exact thing" from "APC resolved this through a different plan".</summary>
    [property: JsonPropertyName("apc_last_good_plan_id")] long? ApcLastGoodPlanId,

    [property: JsonPropertyName("apc_last_good_plan_forcing_type")] string? ApcLastGoodPlanForcingType,

    [property: JsonPropertyName("apc_last_good_plan_is_forced")] bool? ApcLastGoodPlanIsForced,

    /// <summary>The collector's <c>NULLIF(last_force_failure_reason_desc, 'NONE')</c> on the last-good plan —
    /// null when it never failed to force.</summary>
    [property: JsonPropertyName("apc_last_good_plan_force_failure_reason")] string? ApcLastGoodPlanForceFailureReason,

    /// <summary><c>execute_action_initiated_by</c> — <c>System</c> when APC applied the recommendation,
    /// <c>User</c> when an operator ran its script.</summary>
    [property: JsonPropertyName("apc_execute_action_initiated_by")] string? ApcExecuteActionInitiatedBy,

    [property: JsonPropertyName("apc_observed_at")] DateTime? ApcObservedAtUtc,

    /* ---- plan_correction: the database's FORCE_LAST_GOOD_PLAN enablement at the newest capture ---- */

    /// <summary><c>force_last_good_plan_actual_state</c> (<c>ON</c> / <c>OFF</c>) for the target's database
    /// in the database's newest plan_correction row inside <see cref="Lookback"/>; null when there is none
    /// (the collector skipped the database or is off).</summary>
    [property: JsonPropertyName("force_last_good_plan_actual_state")] string? ForceLastGoodPlanActualState,

    [property: JsonPropertyName("enablement_observed_at")] DateTime? EnablementObservedAtUtc)
{
    /// <summary>#13012: the time of the newest forced-plan capture of the target's database, null when none was read. A forced plan
    /// observed at this very time comes from the capture, any other from <c>query_store_stats</c>.</summary>
    [JsonPropertyName("forced_plans_captured_at"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTime? ForcedPlansCapturedAtUtc { get; init; }

    /// <summary>When <see cref="ForceFailureCount"/> was observed, set only where that is not <see cref="PlanObservedAtUtc"/>: SQL Server
    /// keeps the count of a plan whose force was removed, so an older row still says it.</summary>
    [JsonPropertyName("force_failure_observed_at"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    public DateTime? ForceFailureObservedAtUtc { get; init; }

    /// <summary>Why the capture read failed (type and SQLSTATE only), null when it did not. The forced state is then as old as each plan's last run.</summary>
    [JsonIgnore]
    public string? ForcedPlansCaptureFailure { get; init; }

    /// <summary>The capture stopped at the collector's row cap, so a plan it does not list is not known to be unforced.</summary>
    [JsonIgnore]
    public bool ForcedPlansCaptureIsCut { get; init; }

    /// <summary>The table a forced state or failure count observed at <paramref name="observedAtUtc"/> comes from, for evidence text.</summary>
    internal string SourceOf(DateTime? observedAtUtc) =>
        observedAtUtc is not null && observedAtUtc == ForcedPlansCapturedAtUtc ? "query_store_forced_plans" : "query_store_stats";

    /// <summary>
    /// How far back the state readers look for a target's newest <c>query_store_stats</c> and <c>plan_correction</c> rows,
    /// shared by both SKUs' readers. Wide enough to span the collectors' schedules with margin and narrow enough that a
    /// plan nobody has executed for a day reads as "not observed" (null) rather than last week's forcing state. It also
    /// bounds the hypertable scan on Darling to one day of one server.
    /// </summary>
    public static readonly TimeSpan Lookback = TimeSpan.FromHours(24);

    /// <summary>The APC enablement spelling the engine uses for a database that is actually forcing.</summary>
    public const string EnablementOn = "ON";

    /// <summary>The <c>plan_forcing_type_desc</c> spelling for a plan automatic plan correction forced.</summary>
    public const string ForcingTypeAuto = "AUTO";

    /// <summary>Nothing observed on any of the three halves — the state read ran and found no row for
    /// this target inside <see cref="Lookback"/>.</summary>
    [JsonPropertyName("is_empty")]
    public bool IsEmpty =>
        PlanObservedAtUtc is null && OtherForcedPlanObservedAtUtc is null &&
        ApcObservedAtUtc is null && EnablementObservedAtUtc is null;

    /// <summary>#13012: a forced-plan capture shows neither this plan nor another one forced, and nothing else was observed. Whether a force of this
    /// plan failed before is then as unknown as with an empty state.</summary>
    [JsonIgnore]
    public bool OnlyACaptureSaysUnforced =>
        ForcedPlansCapturedAtUtc is not null && PlanIsForced == false && ForceFailureCount is null &&
        OtherForcedPlanObservedAtUtc is null && ApcObservedAtUtc is null && EnablementObservedAtUtc is null;

    /// <summary>FORCE_LAST_GOOD_PLAN is ON for this target's database (case-insensitive on the stored
    /// spelling; false when unknown — an unknown enablement never changes the verb).</summary>
    [JsonPropertyName("apc_is_on")]
    public bool ApcIsOn =>
        string.Equals(ForceLastGoodPlanActualState, EnablementOn, StringComparison.OrdinalIgnoreCase);
}

/// <summary>
/// The identity of one force-plan target inside one server, the key the state readers return their rows under and
/// <c>FactRemediation.BuildStructuredRemediation</c> looks them up by. Database names compare case-insensitively because
/// SQL Server's do under every default collation and the extractor and collectors spell them from different DMVs.
/// </summary>
public readonly record struct ForcePlanTargetKey(string Database, long QueryId, long PlanId)
{
    public static ForcePlanTargetKey Of(ForcePlanTarget target) =>
        new(target.Database, target.QueryId, target.PlanId);

    /// <summary>The comparer every state dictionary is built with.</summary>
    public static IEqualityComparer<ForcePlanTargetKey> Comparer { get; } = new KeyComparer();

    private sealed class KeyComparer : IEqualityComparer<ForcePlanTargetKey>
    {
        public bool Equals(ForcePlanTargetKey x, ForcePlanTargetKey y) =>
            x.QueryId == y.QueryId && x.PlanId == y.PlanId &&
            string.Equals(x.Database, y.Database, StringComparison.OrdinalIgnoreCase);

        public int GetHashCode(ForcePlanTargetKey key) =>
            HashCode.Combine(
                StringComparer.OrdinalIgnoreCase.GetHashCode(key.Database ?? string.Empty),
                key.QueryId,
                key.PlanId);
    }
}

/// <summary>
/// One named blocker with its evidence (#3652). <see cref="Name"/> is the contract string an agent or the bot branches
/// on (the same string as in <c>StructuredForcePlanTarget.Blockers</c>). <see cref="Evidence"/> quotes the store values
/// and the snapshot's <c>collection_time</c>, so a stale snapshot is visible in the verdict.
/// </summary>
public sealed record ForcePlanBlocker(
    [property: JsonPropertyName("blocker")] string Name,
    [property: JsonPropertyName("evidence")] string Evidence);

/// <summary>
/// The blocker vocabulary, consumer-API strings like the alert fact names: add freely, never respell. The first two are
/// #2138's and the rest #3652's.
/// </summary>
public static class ForcePlanBlockerNames
{
    /// <summary>#2138 gap 3: the query also carries the PSP signature — forcing pins one shape for every
    /// parameter value.</summary>
    public const string ParameterSensitivityCoFired = "parameter_sensitivity_cofired";

    /// <summary>#1882 as data: the regression was measured on a non-primary replica but the statement
    /// forces on the primary.</summary>
    public const string SecondaryReplicaEvidence = "secondary_replica_evidence";

    /// <summary>Automatic plan correction is doing this: the target plan is forced with
    /// <c>plan_forcing_type = AUTO</c>, or the engine's recommendation on this query is
    /// <c>Verifying</c> / <c>Success</c> (on this plan or, via a different forced AUTO plan, on the query).
    /// A manual <c>sp_query_store_force_plan</c> replaces the AUTO forcing and removes the engine's revert
    /// path, hijacking an in-flight correction.</summary>
    public const string ApcOwnsIt = "apc_owns_it";

    /// <summary>A plan is already forced by hand: on the target plan there is nothing to do; on a different
    /// plan of the same query, forcing the target would silently replace it (one forced plan per query) —
    /// a conflict to decide on purpose, not a force to add.</summary>
    public const string AlreadyForced = "already_forced";

    /// <summary>Forcing THIS plan is a known failure: <c>force_failure_count &gt; 0</c> on it (the Forced
    /// Plan Failing family's own evidence), or the engine's recommendation on it ended
    /// <c>Reverted</c> / <c>ForcingFailed</c>.</summary>
    public const string ForcingFailedOnThisPlan = "forcing_failed_on_this_plan";

    /// <summary>The engine recommended this very plan and then withdrew the recommendation
    /// (<c>Expired</c>, reason quoted — <c>TempTableChanged</c>, <c>SchemaChanged</c>,
    /// <c>StatisticsChanged</c>, <c>VerificationAborted</c>, ...). Contraindicated by the engine's own
    /// reasoning, which the evidence names.</summary>
    public const string ApcWithdrewIt = "apc_withdrew_it";

    /// <summary>The engine already resolved this query's regression (<c>Success</c>) through a DIFFERENT
    /// plan than the one proposed; the evidence says which.</summary>
    public const string ApcResolvedDifferently = "apc_resolved_differently";
}
