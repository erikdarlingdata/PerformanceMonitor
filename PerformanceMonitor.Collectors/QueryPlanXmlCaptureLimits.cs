/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Per-row cap on captured cached-plan XML (query_stats and procedure_stats): large plans cost large-object-heap allocations
/// and Gen2 pauses that stall every collector. An over-cap row ships NULL, never a placeholder string (#2312), and keeps its
/// numeric columns. <c>collect.oversized_plan_backlog</c> fetches the plan later (#3392), for the rows
/// <see cref="ExceedsCaptureCap"/> picks. The cap size is measured in #3392.
/// </summary>
public static class QueryPlanXmlCaptureLimits
{
    public const int MaxCapturedPlanXmlBytes = 512 * 1024;

    /// <summary>
    /// Whether a plan-XML size is over the cap, the same comparison as the collectors' SQL <c>CASE</c>: strictly greater.
    /// <para>Null is false: it is no measurement (capture off, or an aged-out <c>plan_handle</c>), and would fill the backlog
    /// with rows that have nothing to fetch.</para>
    /// </summary>
    public static bool ExceedsCaptureCap(long? measuredBytes) => measuredBytes > MaxCapturedPlanXmlBytes;
}
