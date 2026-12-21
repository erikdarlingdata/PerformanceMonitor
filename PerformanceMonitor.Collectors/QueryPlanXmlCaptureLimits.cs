/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

namespace PerformanceMonitor.Collectors;

/// <summary>
/// Cap on one row's captured cached-plan XML (query_stats and procedure_stats, via
/// <c>sys.dm_exec_text_query_plan</c>). A row over the cap ships NULL instead of the XML.
/// <para>Row count is already bounded by <c>TOP (200)</c>, but one plan document can be several MB, and the client
/// drain of a few oversized rows dominates the cycle. <c>GetString</c> materializes each value as one managed
/// string (a large-object-heap allocation), and a Gen2 pause there stalls every collector in the process. The
/// byte cap bounds that allocation, which <c>CommandBehavior.SequentialAccess</c> alone would not. Streaming the
/// XML is unbuilt because it changes the store-write contract (<see cref="QueryStatsCollector.PerItemWallClockBudget"/>
/// is the safety net).</para>
/// <para>The cap is per row, not a running total like <see cref="QueryStoreCollector.MaxTextBytesPerDatabase"/>,
/// because the row count is already bounded. The value is NULL, never a placeholder string (#2312), so an
/// omitted plan cannot read as content. The row's numeric columns are still captured.</para>
/// <para>The NULL is a content decision: the same plan ships NULL every cycle. The content is fetched later by
/// <c>collect.oversized_plan_backlog</c> and its one-plan-at-a-time sweep (#3392). <see cref="ExceedsCaptureCap"/>
/// picks the rows the backlog takes.</para>
/// <para>512 KB is the knee of the measured size distribution: it takes over half the plan bytes while touching
/// about 5% of rows, and a 2 MB cap left most of the payload untouched (#3392).</para>
/// </summary>
public static class QueryPlanXmlCaptureLimits
{
    public const int MaxCapturedPlanXmlBytes = 512 * 1024;

    /// <summary>
    /// Whether a measured plan-XML size is over the cap, the same comparison the collectors' SQL <c>CASE</c> makes.
    /// <para>Strictly greater: a plan of exactly <see cref="MaxCapturedPlanXmlBytes"/> is captured.</para>
    /// <para>Null is false. Plan capture off, or a <c>plan_handle</c> that aged out before the OUTER APPLY
    /// (NULL <c>DATALENGTH</c>), is no measurement, and reading it as oversized would fill the backlog with rows
    /// that have no content to fetch.</para>
    /// </summary>
    public static bool ExceedsCaptureCap(long? measuredBytes) => measuredBytes > MaxCapturedPlanXmlBytes;
}
