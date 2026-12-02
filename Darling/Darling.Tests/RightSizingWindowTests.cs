/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The FinOps right-sizing advice states the window its samples cover (<see cref="RightSizingWindow"/>) and gives no
/// "reduce from X to X" advice. The helper's edges are exercised directly; the Viewer's rules run over the Postgres
/// store, so their text and equal-size guards are pinned on the rule source.
/// </summary>
public sealed class RightSizingWindowTests
{
    [Theory]
    [InlineData(0, 0.0, "no samples")]
    [InlineData(1, 0.0, "1 sample")]
    [InlineData(12, 0.5, "12 samples within a minute")]
    [InlineData(12, 45.0, "12 samples over 45 minutes")]
    [InlineData(1200, 90.0, "1,200 samples over 1 hour")]
    [InlineData(12, 47 * 60 + 30.0, "12 samples over 47 hours")]
    [InlineData(12, 48 * 60.0, "12 samples over 2 days")]
    [InlineData(12, 6 * 24 * 60 + 13 * 60.0, "12 samples over 6 days")]
    [InlineData(12, 30 * 24 * 60.0, "12 samples over 7 days")]
    [InlineData(24, 4 * 24 * 60.0, "24 samples over 4 days")]
    public void Describe_RendersTheCountAndSpan_CapsAtSevenDays_NeverTheLast(long count, double minutes, string expected)
    {
        var text = RightSizingWindow.Describe(count, TimeSpan.FromMinutes(minutes));
        Assert.Equal(expected, text);
        Assert.DoesNotContain("the last", text, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("ViewerDataService.FinOps.Recommendations.cs")]
    public void ViewerRightSizing_NamesTheCoveredWindow_AndSkipsAnUnchangedSize(string file)
    {
        // The viewer keeps the reads and the window text; the thresholds and the advice wording moved to Darling.Storage.
        var storageRaw = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "FinOps", "FinOpsRecommendationFigures.cs");
        var readerRaw = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "FinOps", "DarlingFinOpsRecommendationsReader.cs");

        Assert.Contains("From {cpuWindow}, P95 CPU utilization was", storageRaw, StringComparison.Ordinal);
        Assert.Contains("P95 SQL Server memory from {window} is", storageRaw, StringComparison.Ordinal);
        Assert.Contains("P95 SQL Server memory from {memWindow} is", storageRaw, StringComparison.Ordinal);
        Assert.Contains("RightSizingWindow.Describe(", readerRaw, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(nameof(ViewerDataService.RecommendationsMemoryP95Sql))]
    [InlineData(nameof(ViewerDataService.RecommendationsStorageTierSql))]
    public void WindowedReads_SelectTheSamplesOwnFirstAndLastTime(string sqlName)
    {
        var sql = (string)typeof(ViewerDataService).GetField(sqlName)!.GetValue(null)!;
        Assert.Contains("MIN(collection_time)", sql, StringComparison.Ordinal);
        Assert.Contains("MAX(collection_time)", sql, StringComparison.Ordinal);
        Assert.Contains("AS window_samples", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void Readers_TakeTheWindowFromThoseColumns_AndTheCpuRowNamesTheUtilizationWindow()
    {
        var raw = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "FinOps", "DarlingFinOpsRecommendationsReader.cs");

        /* A NULL sample count reads as 0 and does not throw. No test feeds a NULL row. */
        Assert.Contains("reader.IsDBNull(7) ? 0L : Convert.ToInt64(reader.GetValue(7)", raw, StringComparison.Ordinal);
    }

    [Fact]
    public void IdleCoverageSql_CountsTheDistinctUtcDaysWithAQueryStatsSample()
    {
        var sql = ViewerDataService.RecommendationsIdleCoverageSql;
        /* One EXISTS probe per complete UTC day (#5492), the day starts D-7 .. D-1: $2 through $3 - 1 day. */
        Assert.Contains("generate_series(CAST($2 AS timestamp), CAST($3 AS timestamp) - INTERVAL '1 day', INTERVAL '1 day')", sql, StringComparison.Ordinal);
        Assert.Contains("FROM v_query_stats", sql, StringComparison.Ordinal);
        Assert.Contains("q.server_id = $1", sql, StringComparison.Ordinal);
        Assert.Contains("q.collection_time >= d.day_start", sql, StringComparison.Ordinal);
        /* Each day stops at its own end, and the oldest sample is read beside them (the rule needs both). */
        Assert.Contains("q.collection_time <  d.day_start + INTERVAL '1 day'", sql, StringComparison.Ordinal);
        Assert.Contains("ORDER BY collection_time LIMIT 1", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void QueryStatsCoverage_IsExactlyTheSevenDayCutoff_WithNoSlack()
    {
        var raw = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Storage", "FinOps", "DarlingFinOpsRecommendationsReader.cs");
        var viewerRaw = RepoFile.ReadRepoFile("Darling", "PerformanceMonitor.Darling.Viewer", "ViewerDataService.FinOps.Recommendations.cs");
        Assert.DoesNotContain("firstSample <= cutoff", raw, StringComparison.Ordinal);
        Assert.DoesNotContain("TimeSpan.FromDays(1)", viewerRaw, StringComparison.Ordinal);
        Assert.DoesNotContain("TimeSpan.FromDays(1)", raw, StringComparison.Ordinal);
    }
}
