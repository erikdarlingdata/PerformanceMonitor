/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// #10416: with a <c>module_name</c> filter, <c>get_query_store_top</c> reads every arm of <c>parts</c> twice (<c>top_keys</c> and <c>ranked</c>)
/// because <c>parts</c> is <c>NOT MATERIALIZED</c> (#10102). A module is a small slice of a window, so <see cref="Apply"/> makes <c>parts</c> a
/// <c>MATERIALIZED</c> CTE keeping only the module's rows. The module test stays in <c>top_keys</c> and <c>ranked</c>, so the rows are unchanged.
/// A call without a module keeps its statement byte for byte.
/// </summary>
internal static class QueryStoreTopModuleParts
{
    private const string PartsHead = "WITH parts AS NOT MATERIALIZED (";
    private const string PartsDefinition = "parts AS NOT MATERIALIZED (";
    private const string RankedHead = "top_keys AS (";

    /// <summary>
    /// <paramref name="sql"/> with <c>parts</c> read once and filtered to <c>$7</c>, the module. A statement that does not open with the
    /// <c>parts</c> CTE (the interval-table reads) is returned as it is. Call it last, after the edits to the arms and tail slots.
    /// </summary>
    internal static string Apply(string sql)
    {
        /* #10941: the interval-start-hour read with a partial edge opens with its edges CTE, and the parts CTE follows it. */
        if (!sql.StartsWith(PartsHead, StringComparison.Ordinal) && !sql.StartsWith(QueryStoreTopStartHours.EdgesHead, StringComparison.Ordinal))
        {
            return sql;
        }

        var partsAt = sql.IndexOf(PartsDefinition, StringComparison.Ordinal);
        var rankedAt = sql.IndexOf(RankedHead, StringComparison.Ordinal);
        var partsEnd = partsAt < 0 || rankedAt < 0 ? -1 : sql.LastIndexOf("),", rankedAt, StringComparison.Ordinal);
        if (partsEnd < partsAt + PartsDefinition.Length)
        {
            throw new InvalidOperationException("The statement opens with the parts CTE but has no top_keys CTE after it to filter by module.");
        }

        /* The close goes in first, at the end of the arms, then the definition is replaced (it sits before the close, so the close's index is not moved by it). */
        return sql
            .Insert(partsEnd, ") AS u\n            WHERE ($7::text IS NULL OR u.module_name = $7)\n        ")
            .Remove(partsAt, PartsDefinition.Length)
            .Insert(partsAt, "parts AS MATERIALIZED (\n            SELECT * FROM (");
    }
}
