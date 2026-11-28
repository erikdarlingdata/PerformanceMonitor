/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4233 ruling item 2: <c>BuildQueryHeatmapSql</c> is hand-copied into two files - the WPF viewer's chart
/// (<see cref="PerformanceMonitor.Darling.Viewer.ViewerDataService"/>) and the MCP/web reader behind
/// get_query_heatmap (<see cref="PerformanceMonitor.Darling.Service.Mcp.DarlingQueryHeatmapReader"/>) -
/// because the headless service must not reference the WPF viewer. A hand-edit that changes only one copy
/// is exactly the kind of drift a reviewer can miss in a large diff, so this pins the text the two share
/// byte-identical: what a row is and which cell it lands in (<c>base</c> and <c>binned</c>: the window and
/// database filters, the metric, the bin and the magnitude CASE), once the bin width is normalized away (a literal
/// 5-minute interval in the viewer vs. the reader's bound $5 parameter).
///
/// <para>What follows <c>binned</c> is not compared as text, because the two differ there on purpose (#9993). The viewer draws
/// the whole window with no cap, so it groups the rows by hash and has no window function, and it cuts the preview at 120 in
/// SQL. The reader is capped to its newest bins, numbers the rows of a cell and returns the whole text (#5320), so the
/// statement filter judges the whole statement before the preview is cut in C#. That the two give the same cells is a live
/// fact, pinned by <c>ViewerQueryHeatmapOracleLiveTests</c>, which runs both statements over one seed. The reader's tail is
/// pinned by <c>DarlingQueryHeatmapSurfaceAndSqlTests.HeatmapSql_CapsFromTheRecentEnd</c>.</para>
///
/// <para>The two <c>HeatmapMetric</c> enums are kept fully qualified rather than imported side by side -
/// each namespace declares its own (the service must not reference the viewer's), and importing both would
/// make every unqualified <c>HeatmapMetric</c> in this file ambiguous. Casting the shared underlying int is
/// how "the same argument" reaches both builders without that ambiguity.</para>
/// </summary>
public sealed class QueryHeatmapSqlTwinParityTests
{
    /// <summary>The line that ends <c>binned</c>, the last CTE the two copies share.</summary>
    private const string BinnedEnd = "FROM base";

    private const string ReaderBinWidth = "date_bin(($5::integer * INTERVAL '1 minute'), collection_time, TIMESTAMP '1970-01-01 00:00:00')";
    private const string ViewerBinWidth = "date_bin(INTERVAL '5 minutes', collection_time, TIMESTAMP '1970-01-01 00:00:00')";

    private static (string Viewer, string Reader) Copies(int metric)
    {
        var viewerSql = PerformanceMonitor.Darling.Viewer.ViewerDataService.BuildQueryHeatmapSql(
            (PerformanceMonitor.Darling.Viewer.HeatmapMetric)metric);
        var readerSql = PerformanceMonitor.Darling.Service.Mcp.DarlingQueryHeatmapReader.BuildQueryHeatmapSql(
            (PerformanceMonitor.Darling.Service.Mcp.HeatmapMetric)metric);

        /* The normalization must actually fire - if a future edit changes the literal/parameter spelling on
           either side, this catches it silently becoming a no-op, which the Assert.Equal alone could miss if an
           unrelated one-sided edit happened to cancel it out. */
        Assert.Contains(ReaderBinWidth, readerSql, StringComparison.Ordinal);
        Assert.Contains(ViewerBinWidth, viewerSql, StringComparison.Ordinal);

        var normalizedReader = readerSql.Replace(ReaderBinWidth, ViewerBinWidth, StringComparison.Ordinal);
        return (viewerSql, normalizedReader);
    }

    /// <summary>The text from <paramref name="from"/> through the one occurrence of <paramref name="marker"/> that follows it.</summary>
    private static string Through(string sql, int from, string marker)
    {
        var at = sql.IndexOf(marker, from, StringComparison.Ordinal);
        Assert.True(at >= 0, $"the statement has no '{marker}'");
        return sql[from..(at + marker.Length)];
    }

    [Theory]
    [InlineData(0)] // Duration
    [InlineData(1)] // Cpu
    [InlineData(2)] // LogicalReads
    [InlineData(3)] // LogicalWrites
    [InlineData(4)] // ExecutionCount
    public void BothCopies_AreByteIdentical_ThroughTheBinnedRows(int metric)
    {
        var (viewerSql, readerSql) = Copies(metric);

        var viewerHead = Through(viewerSql, 0, BinnedEnd);
        var readerHead = Through(readerSql, 0, BinnedEnd);

        Assert.Contains("binned AS (", viewerHead, StringComparison.Ordinal);
        Assert.Contains("ELSE 6", viewerHead, StringComparison.Ordinal);
        Assert.Equal(viewerHead, readerHead);
    }
}
