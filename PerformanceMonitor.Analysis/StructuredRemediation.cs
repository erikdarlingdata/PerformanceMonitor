/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Text.Json.Serialization;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The machine-first projection of a remediation (#2138): the decisions the prose caution and disclosure blocks carry, as named
/// fields, so an agent never has to regex a T-SQL comment. Built at read time from the persisted
/// <see cref="ForcePlanTarget"/>s and never persisted itself, so there is one source of truth. Property names are snake_case by
/// attribute because the MCP surfaces carry no naming policy.
/// <para>Force-plan only so far: other verbs return null from the builder.</para>
/// <para>#3652: <see cref="Guidance"/> is the remediation-level sentence for when automatic plan correction is ON for at least
/// one target's database: the engine is doing this, so intervene only if it reverts or expires (#8628: a target whose
/// recommendation is already Reverted or Expired is told the engine has backed out). Null when no target is under APC.
/// Per-target detail is on <see cref="StructuredForcePlanTarget.Guidance"/>.</para>
/// </summary>
public sealed record StructuredRemediation(
    [property: JsonPropertyName("fact_key")] string FactKey,
    [property: JsonPropertyName("verb")] string Verb,
    [property: JsonPropertyName("force_plan_targets")] IReadOnlyList<StructuredForcePlanTarget> ForcePlanTargets,
    [property: JsonPropertyName("guidance")] string? Guidance = null);

/// <summary>
/// One force-plan target, machine-first. The verdict half (<see cref="Eligible"/> / <see cref="Blockers"/>) is the auto-force
/// bot's policy surface, filled by <c>FactRemediation.ForcePlanBlockers</c>, the same function the bot consults before acting,
/// so "never auto-force a flagged target" is a testable data contract. The artifacts are split
/// (<see cref="ForceSql"/> / <see cref="UnforceSql"/> / <see cref="VerifySql"/>) because agents compose steps. All three are
/// advisory: the read-only MCP surfaces never execute anything.
/// <para><b>#3652.</b> <see cref="Blockers"/> is the list of names (the #2138 wire contract, which
/// <c>OperatorRemediationGate</c> and the bot branch on) and <see cref="Eligible"/> is <c>blockers.Count == 0</c>. The list is
/// built from the persisted target and a read-time <see cref="ForcePlanTargetState"/>, so eligible means eligible rather than
/// "not PSP, not on a secondary". The additions carry defaults so hand-built construction sites keep compiling:
/// <see cref="BlockerEvidence"/> pairs every blocker with the store values and snapshot time it was built from,
/// <see cref="ForcingState"/> is the raw state, <see cref="StateNote"/> is non-null whenever the state was not available
/// (reader failed, or no row inside the lookback) so the verdict never reads clean by silence, and <see cref="ApcMode"/> /
/// <see cref="Guidance"/> carry the verb change when FORCE_LAST_GOOD_PLAN is ON for the target's database.
/// <see cref="ForceSql"/> stays present under every blocker for the operator who has read the evidence and decided, and the
/// Apply affordance reads <see cref="Eligible"/>.</para>
/// </summary>
public sealed record StructuredForcePlanTarget(
    [property: JsonPropertyName("database")] string Database,
    [property: JsonPropertyName("query_id")] long QueryId,
    [property: JsonPropertyName("plan_id")] long PlanId,
    [property: JsonPropertyName("latest_plan_hash")] string? LatestPlanHash,
    [property: JsonPropertyName("best_plan_hash")] string? BestPlanHash,
    [property: JsonPropertyName("replica_role")] string? ReplicaRole,
    [property: JsonPropertyName("eligible")] bool Eligible,
    [property: JsonPropertyName("blockers")] IReadOnlyList<string> Blockers,
    [property: JsonPropertyName("evidence")] StructuredForcePlanEvidence Evidence,
    [property: JsonPropertyName("force_sql")] string ForceSql,
    [property: JsonPropertyName("unforce_sql")] string UnforceSql,
    [property: JsonPropertyName("verify_sql")] string VerifySql,
    [property: JsonPropertyName("blocker_evidence")] IReadOnlyList<ForcePlanBlocker>? BlockerEvidence = null,
    [property: JsonPropertyName("forcing_state")] ForcePlanTargetState? ForcingState = null,
    [property: JsonPropertyName("state_note")] string? StateNote = null,
    [property: JsonPropertyName("apc_mode")] string? ApcMode = null,
    [property: JsonPropertyName("guidance")] string? Guidance = null);

/// <summary>
/// The numbers behind a target's verdict — only what the persisted target actually carries, nothing
/// re-derived or estimated at read time.
/// </summary>
public sealed record StructuredForcePlanEvidence(
    [property: JsonPropertyName("regression_factor")] double RegressionFactor,
    [property: JsonPropertyName("latest_cpu_per_exec_us")] double LatestCpuPerExecUs,
    [property: JsonPropertyName("best_cpu_per_exec_us")] double BestCpuPerExecUs,
    [property: JsonPropertyName("parameter_sensitivity_cofired")] bool ParameterSensitivityCoFired,
    /* #4736: when the best plan last ran (ISO-8601 UTC) and how many days before the analysis window's end
       that was, one pair per target. Both are what the persisted target carries, the age rounded to a tenth of
       a day. The stamp is null when the target carried no last-seen time; the age is null then too, and also
       when the finding it came from had no window end. Display only, never a blocker. Appended with defaults
       so the hand-built construction sites keep compiling. */
    [property: JsonPropertyName("best_plan_last_seen_utc")] string? BestPlanLastSeenUtc = null,
    [property: JsonPropertyName("best_plan_age_days")] double? BestPlanAgeDays = null);
