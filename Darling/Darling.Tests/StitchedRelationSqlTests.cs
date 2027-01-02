/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #3653 A6 (design v2 §2): <see cref="RollupCoverage.StitchedRelationSql"/>, the SQL builder that stitches a
/// frozen legacy rollup to its interval-honest successor at the successor's first bucket, on both tiers.
/// Pure — no live store — so every shape is pinned without a rig.
/// </summary>
public sealed class StitchedRelationSqlTests
{
    private static readonly DateTime Now = new(2026, 9, 24, 12, 0, 0, DateTimeKind.Utc);

    private static DateTime DaysAgo(double days) => Now.AddDays(-days);

    private const string Legacy = TimescaleSupport.QueryStatsHourlyView;
    private const string Successor = TimescaleSupport.QueryStatsIntervalHourlyView;

    /* ─────────────────────────── legacy-only ─────────────────────────── */

    [Fact]
    public void NoSuccessor_IsByteIdenticalToTodaysSingleRelationText()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStoreStatsHourlyView] = DaysAgo(5) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All);

        var sql = coverage.StitchedRelationSql(TimescaleSupport.QueryStoreStatsHourlyView, "f", DaysAgo(10), RollupCoverage.StitchTier.Hourly);

        Assert.Equal($"collect.{TimescaleSupport.QueryStoreStatsHourlyView} AS f", sql);
    }

    [Fact]
    public void SuccessorAbsentFromAvailability_IsLegacyOnly()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [Legacy] = DaysAgo(80) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.WithoutIntervalHourlies);

        var sql = coverage.StitchedRelationSql(Legacy, "f", DaysAgo(10), RollupCoverage.StitchTier.Hourly);

        Assert.Equal($"collect.{Legacy} AS f", sql);
    }

    [Fact]
    public void LegacyEmpty_IsSuccessorOnly()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [Successor] = DaysAgo(3) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All);

        var sql = coverage.StitchedRelationSql(Legacy, "f", DaysAgo(10), RollupCoverage.StitchTier.Hourly);

        Assert.Equal($"collect.{Successor} AS f", sql);
    }

    [Fact]
    public void SuccessorEmpty_IsLegacyOnly()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [Legacy] = DaysAgo(80) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All);

        var sql = coverage.StitchedRelationSql(Legacy, "f", DaysAgo(10), RollupCoverage.StitchTier.Hourly);

        Assert.Equal($"collect.{Legacy} AS f", sql);
    }

    /* ─────────────────────────── stitched ─────────────────────────── */

    [Fact]
    public void SuccessorReachesBeforeWindowStart_IsSuccessorOnly()
    {
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [Legacy] = DaysAgo(80), [Successor] = DaysAgo(80) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All);

        var sql = coverage.StitchedRelationSql(Legacy, "f", DaysAgo(10), RollupCoverage.StitchTier.Hourly);

        Assert.Equal($"collect.{Successor} AS f", sql);
    }

    /* ─────────────────────────── daily tier ─────────────────────────── */

    [Fact]
    public void DailyStitch_SuccessorAbsentFromAvailability_IsLegacyOnly_ByteIdenticalToToday()
    {
        /* Pre-LB shape (RollupAvailability.WithoutIntervalDailies): the successor daily's name is not in
           RollupAvailability at all, so Has() answers false — legacy-only, even though BOTH the successor
           daily's and its successor hourly's floors happen to be cached (a store whose store-schema probe
           predates LB but whose floor dictionary was seeded anyway; Has() is the authoritative gate, never the
           floor). Both floors are seeded so that, absent the gate, StitchedRelationSql would have enough to
           build a stitch instead of falling through some other null check — this proves the gate itself, not a
           side effect of a missing floor. Byte-identical to today's un-stitched single-relation text
           (#3653 A6 design v2 §2). */
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal)
            {
                [TimescaleSupport.QueryStatsDailyView] = DaysAgo(200),
                ["query_stats_interval_daily"] = DaysAgo(5),
                [TimescaleSupport.QueryStatsIntervalHourlyView] = DaysAgo(5),
            },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.WithoutIntervalDailies);

        var sql = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", DaysAgo(10), RollupCoverage.StitchTier.Daily);

        Assert.Equal($"collect.{TimescaleSupport.QueryStatsDailyView} AS f", sql);
    }

    [Fact]
    public void DailyStitch_SuccessorPresentButEmpty_IsLegacyOnly()
    {
        /* The successor daily is registered and available (Has() true) but has never been refreshed or
           backfilled — no floor. Empty never wins while the legacy holds rows (#3653 A6 design v2 §2). */
        var coverage = new RollupCoverage(
            new Dictionary<string, DateTime>(StringComparer.Ordinal) { [TimescaleSupport.QueryStatsDailyView] = DaysAgo(200) },
            new Dictionary<string, DateTime>(StringComparer.Ordinal),
            RollupAvailability.All);

        var sql = coverage.StitchedRelationSql(TimescaleSupport.QueryStatsDailyView, "f", DaysAgo(10), RollupCoverage.StitchTier.Daily);

        Assert.Equal($"collect.{TimescaleSupport.QueryStatsDailyView} AS f", sql);
    }
}
