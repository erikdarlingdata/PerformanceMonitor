/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10098: the Daily Summary asks the coverage probe for the floors of <see cref="TimescaleSupport.DailySummaryFloorViews"/> only.
/// This is the oracle that makes that safe: the statement rendered from a coverage that carries those floors alone is the
/// statement rendered from a coverage that carries every rollup's floor, for every tier, rollup shape and window start, so the
/// rows the statement reads never depend on a floor the probe left unmeasured.
/// </summary>
public sealed class DailySummarySubsetFloorTests
{
    private static readonly DateTime LegacyFloor = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

    private static IEnumerable<(string Name, RollupAvailability Availability)> Availabilities()
    {
        yield return ("all", RollupAvailability.All);
        yield return ("no interval hourlies", RollupAvailability.WithoutIntervalHourlies);
        yield return ("no interval dailies", RollupAvailability.WithoutIntervalDailies);
        yield return ("no wait rollups", RollupAvailability.All with { WaitStatsDaily = false, WaitStatsHourly = false });
        yield return ("wait daily only", RollupAvailability.All with { WaitStatsHourly = false });
        yield return ("none", RollupAvailability.None);
    }

    /// <summary>The floors of every legacy and successor rollup in every family, the successors laid out as
    /// <paramref name="shape"/> says: they hold the whole window, they start three days after the legacy (a stitch), or they hold
    /// nothing (no floor at all).</summary>
    private static Dictionary<string, DateTime> AllFloors(string shape)
    {
        var successorFloor = shape == "stitch" ? LegacyFloor.AddDays(3) : LegacyFloor;
        var floors = new Dictionary<string, DateTime>(StringComparer.Ordinal);
        foreach (var (legacy, successor, _) in TimescaleSupport.SupersededHourlyRollups)
        {
            floors[legacy] = LegacyFloor;
            if (shape != "absent")
            {
                floors[successor] = successorFloor;
            }
        }

        foreach (var (legacyDaily, successorDaily, successorHourly) in TimescaleSupport.SupersededDailyRollups)
        {
            floors[legacyDaily] = LegacyFloor;
            if (shape != "absent")
            {
                floors[successorDaily] = successorFloor;
                floors[successorHourly] = successorFloor;
            }
        }

        /* #11787: the io rollups, which the tier router and the stitch read when the legacy and interval floors are absent. */
        foreach (var (_, ioHourly) in TimescaleSupport.IoSupersededHourlyRollups)
        {
            if (shape != "absent")
            {
                floors[ioHourly] = successorFloor;
            }
        }

        foreach (var (_, ioDaily) in TimescaleSupport.IoSupersededDailyRollups)
        {
            if (shape != "absent")
            {
                floors[ioDaily] = successorFloor;
            }
        }

        return floors;
    }

    [Fact]
    public void TheStatement_FromTheDailySummaryFloorsAlone_IsTheStatementFromEveryFloor()
    {
        var subsetViews = TimescaleSupport.DailySummaryFloorViews.ToHashSet(StringComparer.Ordinal);
        Assert.Equal(6, subsetViews.Count);

        var windowStarts = new[]
        {
            new DateTime(2000, 1, 1, 0, 0, 0, DateTimeKind.Unspecified),
            LegacyFloor.AddDays(2),
            LegacyFloor.AddDays(40),
        };

        var compared = 0;
        var stitched = 0;
        foreach (var shape in new[] { "whole", "stitch", "absent" })
        {
            var full = AllFloors(shape);
            var subset = full.Where(kv => subsetViews.Contains(kv.Key)).ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.Ordinal);
            Assert.True(full.Count > subset.Count, "the full set carries floors the subset leaves out");

            var fullCeilings = full.ToDictionary(kv => kv.Key, kv => kv.Value.AddDays(200), StringComparer.Ordinal);
            var subsetCeilings = subset.ToDictionary(kv => kv.Key, kv => kv.Value.AddDays(200), StringComparer.Ordinal);
            var raw = new Dictionary<string, DateTime>(StringComparer.Ordinal);

            foreach (var (name, availability) in Availabilities())
            {
                var fullCoverage = new RollupCoverage(full, raw, availability, fullCeilings);
                var subsetCoverage = new RollupCoverage(subset, raw, availability, subsetCeilings);

                foreach (var start in windowStarts)
                {
                    foreach (var tier in new[] { RetentionTier.Raw, RetentionTier.Hourly, RetentionTier.Daily })
                    {
                        var expected = DailySummarySql.RangeSqlFor(tier, fullCoverage, start);
                        var actual = DailySummarySql.RangeSqlFor(tier, subsetCoverage, start);
                        Assert.True(
                            string.Equals(expected, actual, StringComparison.Ordinal),
                            $"availability '{name}', successors '{shape}', window start {start:yyyy-MM-dd}, tier {tier}: the subset coverage renders another statement");
                        compared++;
                        if (shape == "stitch" && tier != RetentionTier.Raw && availability.QueryGrainIntervalHourly)
                        {
                            stitched++;
                        }
                    }
                }

                /* The router reads the legacy pair's floors through the same coverage. */
                foreach (var view in subsetViews)
                {
                    Assert.Equal(fullCoverage.FloorOf(view), subsetCoverage.FloorOf(view));
                }
            }
        }

        Assert.Equal(3 * 6 * 3 * 3, compared);
        Assert.True(stitched > 0, "the oracle renders at least one stitched statement");
    }
}
