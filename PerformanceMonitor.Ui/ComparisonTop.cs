/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The rows of a query comparison: the <see cref="Top"/> most executed queries of each window, WAITFOR shells left out of both (#13812).
/// The statement ranks some more candidates than that, and a shell gives its place to the next one.
/// </summary>
public static class ComparisonTop
{
    /// <summary>How many queries of each window a comparison shows.</summary>
    public const int Top = 100;

    /// <summary>The first read's extra candidates per window. Up to this many shells need no second read.</summary>
    public const int FirstExtra = 5;

    /// <summary>The second read's extra candidates per window, the bound of the other top lists' fill.</summary>
    public const int MaxExtra = 200;

    private static readonly Regex s_cut = new(@"\bLIMIT 100\b", RegexOptions.CultureInvariant);

    /// <summary>A comparison statement with both of its <c>LIMIT 100</c> cuts at <paramref name="candidates"/>.</summary>
    public static string WithCandidates(string sql, int candidates) =>
        s_cut.IsMatch(sql)
            ? s_cut.Replace(sql, string.Create(CultureInfo.InvariantCulture, $"LIMIT {candidates}"))
            : throw new InvalidOperationException("The comparison statement has no LIMIT 100 cut.");

    /// <summary>
    /// Reads the candidates, texts included, and answers the rows to show. <paramref name="read"/> gets the candidates per window.
    /// <paramref name="alsoLeftOut"/> names rows that give their place to the next one as a shell does (#13856).
    /// </summary>
    public static async Task<List<QueryStatsComparisonItem>> ReadAsync(
        Func<int, Task<List<QueryStatsComparisonItem>>> read, Func<QueryStatsComparisonItem, bool>? alsoLeftOut = null)
    {
        ArgumentNullException.ThrowIfNull(read);
        bool LeftOut(QueryStatsComparisonItem row) => IsShell(row) || alsoLeftOut?.Invoke(row) == true;
        var rows = await read(Top + FirstExtra).ConfigureAwait(false);
        /* Fewer rows than one window's candidates: neither window was cut, so a second read has nothing to add. */
        if (rows.Count >= Top + FirstExtra && rows.Count(LeftOut) > FirstExtra)
        {
            rows = await read(Top + MaxExtra).ConfigureAwait(false);
        }

        return Keep(rows.Where(r => !LeftOut(r)).ToList());
    }

    /// <summary>The rows in the top of either window, in the order they came.</summary>
    private static List<QueryStatsComparisonItem> Keep(List<QueryStatsComparisonItem> queries)
    {
        var kept = TopOf(queries, r => r.ExecutionCount).Concat(TopOf(queries, r => r.BaselineExecutionCount)).ToHashSet();
        return queries.Where(kept.Contains).ToList();
    }

    private static IEnumerable<QueryStatsComparisonItem> TopOf(List<QueryStatsComparisonItem> rows, Func<QueryStatsComparisonItem, long> executions) =>
        rows.Where(r => executions(r) > 0)
            .OrderByDescending(executions)
            .ThenBy(r => r.QueryHash, StringComparer.Ordinal)
            .ThenBy(r => r.DatabaseName, StringComparer.Ordinal)
            .Take(Top);

    private static bool IsShell(QueryStatsComparisonItem row) => WaitForText.StartsWithWaitFor(row.QueryText);
}
