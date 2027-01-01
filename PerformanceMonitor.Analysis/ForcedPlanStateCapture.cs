/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis;

/// <summary>One forced plan of a capture. <paramref name="RemovedSince"/>: a stats row newer than the capture says it is not forced any more.</summary>
public sealed record CapturedForce(long QueryId, long PlanId, string? ForcingType, long? FailureCount, string? FailureReason, bool RemovedSince);

/// <summary>A database's newest <c>query_store_forced_plans</c> capture: its time, whether it stopped at the collector's row cap, and the forced
/// plans of the target queries. Both apps' force-plan state readers use it.</summary>
public sealed record ForcedPlanStateCapture(DateTime CapturedAtUtc, bool IsCut, List<CapturedForce> Forces)
{
    /// <summary>
    /// The stats state with the newest forced-plan capture of the database over it (#13012): a stats row counts only when it is newer than the
    /// capture. SQL Server keeps one forced plan per query, so of two forced at different times the later force replaced the earlier one. A plan
    /// that a cut capture does not list keeps its stats answer.
    /// </summary>
    public ForcePlanTargetState Over(ForcePlanTargetKey key, ForcePlanTargetState stats)
    {
        var at = CapturedAtUtc;
        var state = stats with { ForcedPlansCapturedAtUtc = at, ForcedPlansCaptureIsCut = IsCut };
        var forces = Forces.Where(f => f.QueryId == key.QueryId).ToList();

        if (!(stats.PlanObservedAtUtc > at))
        {
            if (forces.Find(f => f.PlanId == key.PlanId) is { } own)
            {
                /* A new force starts the engine's failure count at 0, so the capture's own count replaces an older one. */
                state = state with
                {
                    PlanIsForced = true,
                    PlanForcingType = own.ForcingType,
                    ForceFailureCount = own.FailureCount,
                    LastForceFailureReason = own.FailureReason,
                    PlanObservedAtUtc = at,
                };
            }
            else if (!IsCut)
            {
                /* The failure count stays: removing a force does not clear it, and only the stats row can say it. */
                state = state with
                {
                    PlanIsForced = false,
                    PlanForcingType = null,
                    PlanObservedAtUtc = at,
                    ForceFailureObservedAtUtc = stats.PlanObservedAtUtc,
                };
            }
        }

        if (!(stats.OtherForcedPlanObservedAtUtc > at))
        {
            var other = forces.Where(f => f.PlanId != key.PlanId && !f.RemovedSince).MinBy(f => f.PlanId);
            if (other is not null || !IsCut)
            {
                state = state with
                {
                    OtherForcedPlanId = other?.PlanId,
                    OtherForcedPlanForcingType = other?.ForcingType,
                    OtherForcedPlanObservedAtUtc = other is null ? null : at,
                };
            }
        }

        if (state.PlanIsForced == true && state.OtherForcedPlanObservedAtUtc is { } otherAt && state.PlanObservedAtUtc is { } planAt && otherAt != planAt)
        {
            state = otherAt > planAt
                ? state with { PlanIsForced = false, PlanForcingType = null, PlanObservedAtUtc = otherAt, ForceFailureObservedAtUtc = planAt }
                : state with { OtherForcedPlanId = null, OtherForcedPlanForcingType = null, OtherForcedPlanObservedAtUtc = null };
        }

        return state;
    }
}
