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
/// The machine-first projection of a remediation (#2138): the prose caution and disclosure decisions as named fields. Built
/// at read time from <see cref="ForcePlanTarget"/>s, never persisted. Names are snake_case by attribute: MCP has no naming
/// policy. Force-plan only so far: other verbs build null.
/// <para>#3652: <see cref="Guidance"/> says, when automatic plan correction is ON for a target's database, to intervene only
/// if it reverts or expires (#8628: a Reverted or Expired target is told the engine backed out). Null with no APC target.
/// Per-target detail: <see cref="StructuredForcePlanTarget.Guidance"/>.</para>
/// </summary>
public sealed record StructuredRemediation(
    [property: JsonPropertyName("fact_key")] string FactKey,
    [property: JsonPropertyName("verb")] string Verb,
    [property: JsonPropertyName("force_plan_targets")] IReadOnlyList<StructuredForcePlanTarget> ForcePlanTargets,
    [property: JsonPropertyName("guidance")] string? Guidance = null);

/// <summary>
/// One force-plan target. <see cref="Eligible"/> / <see cref="Blockers"/> are the auto-force bot's policy, filled by
/// <c>FactRemediation.ForcePlanBlockers</c>, which the bot consults before acting. <see cref="ForceSql"/> /
/// <see cref="UnforceSql"/> / <see cref="VerifySql"/> are advisory: read-only MCP surfaces never execute them.
/// <para>#3652: <see cref="Blockers"/> is the #2138 wire contract (<c>OperatorRemediationGate</c> and the bot branch on it),
/// and <see cref="Eligible"/> is <c>blockers.Count == 0</c>. <see cref="StateNote"/> is non-null whenever state was
/// unavailable, so silence never reads clean. <see cref="ForceSql"/> stays under every blocker for an operator who has
/// decided. The Apply button reads <see cref="Eligible"/>. The added members have defaults for hand-built sites.</para>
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
