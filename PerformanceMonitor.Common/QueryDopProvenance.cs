/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Common;

/// <summary>
/// #3648: the DOP sentence for a query-stats drill-down row, shared by Lite and Darling. The DMV's <c>max_dop</c> is a per-plan
/// high-water mark, so a MAX over plans can name a stale one. The headline is the newest plan's reading and <see cref="Note"/>
/// speaks only when the history disagrees. 0 is not a DOP, NULL means unknown.
/// </summary>
public static class QueryDopProvenance
{
    /// <summary>
    /// Null unless a plan ran at a HIGHER DOP than the newest reports, or the newest is unknown and a parallel plan is on record.
    /// </summary>
    public static string? Note(int? newestPlanMaxDop, int? maxDopAnyPlan, DateTime? maxDopAnyPlanLastSeen, long planCount)
    {
        if (maxDopAnyPlan is null)
        {
            /* No row in the group carried a reading at all — nothing to compare, nothing to say. */
            return null;
        }

        if (newestPlanMaxDop is { } newest && maxDopAnyPlan <= newest)
        {
            /* The newest plan's reading IS the group's maximum: one honest number, no history behind it. */
            return null;
        }

        if (newestPlanMaxDop is null && maxDopAnyPlan <= 1)
        {
            /* Newest reading unknown, and the only plans on record were serial: "unknown" is already the
               whole truth, and there is no parallel plan to disclose. */
            return null;
        }

        var headline = newestPlanMaxDop is { } known
            ? $"DOP {known.ToString(CultureInfo.InvariantCulture)}"
            : "DOP unknown for the newest plan";

        var until = maxDopAnyPlanLastSeen is { } seen
            ? $" until {seen.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)}"
            : string.Empty;

        var plans = planCount == 1
            ? "1 plan in window"
            : $"{planCount.ToString(CultureInfo.InvariantCulture)} plans in window";

        return $"{headline} (a parallel plan ran at {maxDopAnyPlan.Value.ToString(CultureInfo.InvariantCulture)}{until}; {plans})";
    }
}
