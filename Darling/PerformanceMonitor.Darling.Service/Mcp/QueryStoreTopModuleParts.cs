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
/// #10416: the statement list of <c>get_query_store_top</c> with a <c>module_name</c> filter, in its daily form
/// (<see cref="DarlingDataReader.QueryStoreTopDailyTableSql"/>) and its hourly edge form (<see cref="QueryStoreTopHourlyEdges.BuildSql"/>),
/// reads every arm of <c>parts</c> twice, once in <c>top_keys</c> and once in <c>ranked</c>, because <c>parts</c> is
/// <c>NOT MATERIALIZED</c> (#10102: materialized, every part row of a call with no module would be written to a work file first).
/// A module is a small slice of a window, so for a call with one that trade reverses: <see cref="Apply"/> makes <c>parts</c> a
/// <c>MATERIALIZED</c> CTE that keeps only the module's rows. The arms are read once, the module's rows go to a work file, and both
/// steps of the rank read that file. The module test stays in <c>top_keys</c> and <c>ranked</c> (a no-op after the filter), so the
/// rows, their values and their order are the statement's own. A call without a module never reaches this and keeps its statement
/// byte for byte.
/// </summary>
internal static class QueryStoreTopModuleParts
{
    private const string PartsHead = "WITH parts AS NOT MATERIALIZED (";
    private const string PartsDefinition = "parts AS NOT MATERIALIZED (";
    private const string RankedHead = "top_keys AS (";

    /// <summary>
    /// <paramref name="sql"/> with <c>parts</c> read once and filtered to <c>$7</c>, the module. A statement that does not open with the
    /// <c>parts</c> CTE (the interval-table reads, which have no summary arms) is returned as it is. Call it last, after the day arms, the
    /// edge margin, the tag filter and the key test, which all edit the arms or the slots in the tail.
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
