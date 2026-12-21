/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

namespace PerformanceMonitor.Darling.Service;

/// <summary>
/// One write's outcome: success, or the error text the journal records. <see cref="Note"/> rides a success that did less than the verb implies
/// (an evict that found nothing cached). Failures feed <see cref="PerformanceMonitor.Analysis.ForcePlanBotHistory.RecentFailedForces"/>' cooldown
/// window, and a plan that aged out on its own must never cool a query down.
/// </summary>
public sealed record PlanForceExecutionResult(bool Succeeded, string? Error, string? Note = null)
{
    public static PlanForceExecutionResult Success { get; } = new(true, null);

    public static PlanForceExecutionResult Failed(string error) => new(false, error);

    public static PlanForceExecutionResult NoOp(string note) => new(true, null, note);
}

/// <summary>The verify read's answer — the inputs <c>ForcePlanSelfReview.Evaluate</c> judges.</summary>
public sealed record PlanForceVerifyResult(
    bool PlanIsStillForced,
    long ForceFailureCount,
    string? LastForceFailureReason,
    long ExecutionsSinceForce,
    double? ObservedCpuPerExecUs);

/// <summary>
/// The bot's only route to a monitored SQL Server (#2138), a seam so the orchestration is testable with a fake and one reviewable place
/// can originate a write statement.
///
/// <para>Phase 1 ships this interface with no implementation: nothing constructs an implementer or hands one to <see cref="PlanForceBot"/>,
/// and <c>PlanForceNoWritePathTests</c> asserts both, plus that the service assembly contains no <c>sp_query_store_force_plan</c>,
/// <c>sp_query_store_unforce_plan</c> or <c>DBCC FREEPROCCACHE</c> string. The write path arrives as its own change (#2731), which has to
/// unlock those pins.</para>
/// </summary>
public interface IPlanForceExecutor
{
    Task<PlanForceExecutionResult> ForcePlanAsync(string database, long queryId, long planId, CancellationToken ct);

    Task<PlanForceExecutionResult> UnforcePlanAsync(string database, long queryId, long planId, CancellationToken ct);

    /// <summary>
    /// The evict-first lever: targeted <c>DBCC FREEPROCCACHE(plan_handle)</c> for every cached plan whose <c>query_plan_hash</c> matches,
    /// giving the optimizer one free shot at recovering before any force. Implemented with the write path (#2731).
    /// </summary>
    Task<PlanForceExecutionResult> EvictPlanAsync(string database, string queryPlanHashHex, CancellationToken ct);

    /// <summary>The self-review's read: did the force stick, and what has the query cost since.
    /// Read-only — safe on any server regardless of gates — but it has nothing to read until a live
    /// force exists, so it too arrives with the write path.</summary>
    Task<PlanForceVerifyResult?> VerifyAsync(string database, long queryId, long planId, DateTime forcedAtUtc, CancellationToken ct);
}
