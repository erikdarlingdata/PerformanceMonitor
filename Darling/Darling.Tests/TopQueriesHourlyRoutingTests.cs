/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4231 stage 3 pins for <see cref="DarlingDataReader.TopQueriesHourlySql"/> and the routed
/// <c>GetTopQueriesByCpuRoutedAsync</c>'s hourly arm. Purely source-level (no live store): the SQL-shape
/// pin RED before this lane (the const did not exist); the source pin RED if a future edit ever names
/// <c>query_stats_interval_hourly</c> / <c>query_stats_hourly</c> directly in the hourly path instead of
/// going through <see cref="PerformanceMonitor.Darling.Storage.RollupCoverage.StitchedRelationSql"/>.
/// </summary>
public sealed class TopQueriesHourlyRoutingTests
{
    /// <summary>The stitched coverage probe is two ordered first-row probes split at the stitch floor, with no
    /// UNION; the single-relation probe reads the spliced relation.</summary>
    [Fact]
    public void HourlyFirstBucketSql_IsLeastOfTwoOrderedFirstRowProbes_WithNoUnion()
    {
        var sql = RollupCoverage.HourlyFirstBucketSql;
        Assert.Contains("least(", sql, StringComparison.Ordinal);
        Assert.Contains("$LEGACY$", sql, StringComparison.Ordinal);
        Assert.Contains("$SUCCESSOR$", sql, StringComparison.Ordinal);
        Assert.Contains("$4", sql, StringComparison.Ordinal);
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(sql, "ORDER BY f.bucket LIMIT 1").Count);
        Assert.DoesNotContain("UNION", sql, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("query_stats_interval_hourly", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void HourlyFirstBucketSingleRelationSql_ReadsThePlaceholderRelation_OrderedWithLimitOne()
    {
        var sql = RollupCoverage.HourlyFirstBucketSingleRelationSql;
        Assert.Contains(DarlingDataReader.TopQueriesHourlyFromPlaceholder, sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY f.bucket LIMIT 1", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("UNION", sql, StringComparison.OrdinalIgnoreCase);
    }




}
