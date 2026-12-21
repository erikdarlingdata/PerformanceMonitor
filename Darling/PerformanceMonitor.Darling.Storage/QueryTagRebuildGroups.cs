/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Which servers of one map pass are rebuilt from one read of the sightings tables (#9705). Pure: no store, no I/O. A group is
/// read once (<see cref="QueryTagMapStore.ReadRebuildRowsAsync"/>) so N servers do not read every block N times, and is bounded by
/// the rows its servers are estimated to have (<see cref="QueryTagMapStore.RebuildGroupRows"/>), which bounds the tagged keys held.
/// </summary>
internal static class QueryTagRebuildGroups
{
    /// <summary>
    /// What the store says of one table and its <c>server_id</c> column. <paramref name="Tuples"/> and <paramref name="Pages"/> are
    /// <c>pg_class.reltuples</c> and <c>relpages</c> (-1 rows for a table never vacuumed or analyzed). <paramref name="CurrentPages"/>
    /// is the heap blocks now. <paramref name="Distinct"/> is <c>pg_stats.n_distinct</c>, none without statistics.
    /// <paramref name="CommonServers"/> and <paramref name="CommonShares"/> are <c>most_common_vals</c> and <c>most_common_freqs</c>.
    /// <paramref name="BlockSize"/> is the store's <c>block_size</c>.
    /// </summary>
    internal sealed record ServerStatistics(
        double Tuples, double Pages, double CurrentPages, double? Distinct, IReadOnlyList<int> CommonServers, IReadOnlyList<double> CommonShares, int BlockSize);

    /// <summary>PostgreSQL's <c>MaxHeapTuplesPerPage</c> for a block of <paramref name="blockSize"/> bytes.</summary>
    internal static int MaxHeapTuplesPerPage(int blockSize) => Math.Max(1, (blockSize - 24) / 28);

    /// <summary>
    /// The rows a table has now, estimated as the planner does: rows per block at the last vacuum or analyze, times the blocks now.
    /// With blocks but no usable count (never analyzed, or counted empty), the rows are the most the blocks can hold
    /// (<see cref="MaxHeapTuplesPerPage"/>): a ceiling, so a large table is never taken for a small one.
    /// </summary>
    internal static double EstimateTableRows(ServerStatistics statistics)
    {
        ArgumentNullException.ThrowIfNull(statistics);

        if (statistics.CurrentPages <= 0)
        {
            return 0;
        }

        if (statistics.Pages <= 0 || statistics.Tuples <= 0)
        {
            return statistics.CurrentPages * MaxHeapTuplesPerPage(statistics.BlockSize);
        }

        return statistics.Tuples / statistics.Pages * statistics.CurrentPages;
    }

    /// <summary>
    /// The rows of one table that the statistics give one server, or none when the store has no plain table of that name. A server among
    /// the most common values gets its share. Any other gets the leftover share split over the remaining distinct servers. A server the
    /// statistics cannot place (for example one added since the last analyze) gets all the table's rows, so it is never taken for a
    /// small one.
    /// </summary>
    internal static double? EstimateRows(ServerStatistics? statistics, int serverId)
    {
        if (statistics is null)
        {
            return null;
        }

        double rows = EstimateTableRows(statistics);
        if (rows == 0)
        {
            return 0;
        }

        if (statistics.Distinct is not { } distinct)
        {
            return rows;
        }

        double commonShare = 0;
        int common = Math.Min(statistics.CommonServers.Count, statistics.CommonShares.Count);
        for (int i = 0; i < common; i++)
        {
            if (statistics.CommonServers[i] == serverId)
            {
                return rows * statistics.CommonShares[i];
            }

            commonShare += statistics.CommonShares[i];
        }

        double otherShare = 1 - commonShare;
        double otherServers = (distinct < 0 ? -distinct * rows : distinct) - common;
        if (otherShare <= 0 || otherServers <= 0)
        {
            return rows;
        }

        return rows * otherShare / Math.Max(1, otherServers);
    }

    /// <summary>
    /// Splits <paramref name="serverIds"/> into groups, in order, each group's estimated rows within <paramref name="budgetRows"/>.
    /// A server over the budget alone, or with no estimate in <paramref name="estimatedRows"/>, is a group of one.
    /// </summary>
    internal static List<List<int>> Form(IReadOnlyList<int> serverIds, IReadOnlyDictionary<int, double>? estimatedRows, double budgetRows)
    {
        ArgumentNullException.ThrowIfNull(serverIds);

        var groups = new List<List<int>>();
        List<int>? open = null;
        double openRows = 0;
        foreach (int serverId in serverIds)
        {
            if (estimatedRows is null || !estimatedRows.TryGetValue(serverId, out double rows) || rows > budgetRows)
            {
                groups.Add(new List<int> { serverId });
                continue;
            }

            if (open is null || openRows + rows > budgetRows)
            {
                open = new List<int>();
                groups.Add(open);
                openRows = 0;
            }

            open.Add(serverId);
            openRows += rows;
        }

        return groups;
    }
}
