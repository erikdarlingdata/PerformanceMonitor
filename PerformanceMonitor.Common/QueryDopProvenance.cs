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
/// #3648: the human sentence behind a query-stats drill-down row's DOP, composed once so Lite and Darling say the
/// byte-identical thing. Sibling of <see cref="QueryStatExtremes"/>.
/// <para><c>v_query_stats.max_dop</c> is <c>sys.dm_exec_query_stats.max_dop</c>, a PER-PLAN high-water mark: the highest DOP
/// one cached plan has run at since it entered the cache. A <c>MAX(max_dop)</c> over <c>(database_name, query_hash)</c>
/// folds every plan the statement ever had in the window into one number, which can name a plan compiled before the
/// instance was pinned to MAXDOP 1 and still cached with its old counter.</para>
/// <para><c>max_dop</c> is therefore the NEWEST plan's reading (the latest <c>collection_time</c> among rows that spent CPU
/// in the window). The cross-plan maximum is <c>max_dop_any_plan</c>, with <c>max_dop_any_plan_last_seen</c> and
/// <c>plan_count</c> (distinct <c>query_plan_hash</c> values) beside it. <see cref="Note"/> prints one sentence when, and
/// only when, that history disagrees with the headline.</para>
/// <para>0 is not a DOP: a serial plan reports 1 and the DMV never reports 0. Every DOP parameter here is nullable and NULL
/// means "unknown", which the note says in words.</para>
/// </summary>
public static class QueryDopProvenance
{
    /// <summary>
    /// The conditional provenance sentence for one drill-down row, or null when the headline tells the whole story. Fires only
    /// when a plan in the group ran at a HIGHER degree of parallelism than the newest plan reports, or when the newest plan's
    /// reading is unknown and a parallel plan is on record.
    /// </summary>
    /// <param name="newestPlanMaxDop">The newest plan's <c>max_dop</c>; null when the DMV row carried none.</param>
    /// <param name="maxDopAnyPlan">The cross-plan maximum over the window; null when no row carried a reading.</param>
    /// <param name="maxDopAnyPlanLastSeen">The latest <c>collection_time</c> at which a row reported that maximum.</param>
    /// <param name="planCount">Distinct <c>query_plan_hash</c> values in the group.</param>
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
