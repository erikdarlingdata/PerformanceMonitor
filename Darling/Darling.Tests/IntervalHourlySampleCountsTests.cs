/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The schedule and retention of the V323 hourly sample-count children (#9960, <see cref="IntervalHourlySampleCounts"/>): each child starts on a
/// minute after its parent's grid slot and the light refresh ceiling, before the heaviest refresh, on a minute no grid refresh, compression
/// policy or other child takes, and keeps its parent's retention.
/// </summary>
public sealed class IntervalHourlySampleCountsTests
{
    public static TheoryData<string, string, int> Children => new()
    {
        { TimescaleSupport.QueryStatsIntervalHourlyView, IntervalHourlySampleCounts.QueryStatsView, IntervalHourlySampleCounts.QueryStatsRefreshMinute },
        { TimescaleSupport.ProcedureStatsIntervalHourlyView, IntervalHourlySampleCounts.ProcedureStatsView, IntervalHourlySampleCounts.ProcedureStatsRefreshMinute },
    };

    /// <summary>
    /// #10226: each child is frozen with its parent (<see cref="TimescaleSupport.FrozenRollupAggregates"/>): the io hourly's own child
    /// (<see cref="IoHourlySampleCounts"/>) serves the hour ledger guard, so neither the parent nor the child keeps a grid slot or a refresh
    /// policy, and the ensure sweep detaches the policy an existing store still has on either.
    /// </summary>
    [Theory]
    [MemberData(nameof(Children))]
    public void EachChildIsFrozenWithItsParent_AndHoldsNoGridSlotOrRefreshPolicy(string parent, string child, int minute)
    {
        _ = minute;
        Assert.Equal(child, IntervalHourlySampleCounts.ChildOf(parent));
        Assert.True(TimescaleSupport.IsFrozenRollupAggregate(parent), parent);
        Assert.True(TimescaleSupport.IsFrozenRollupAggregate(child), child);
        Assert.DoesNotContain(parent, TimescaleSupport.HourlyRefreshPhaseOrder);
        Assert.DoesNotContain(child, TimescaleSupport.HourlyRefreshPhaseOrder);
        Assert.DoesNotContain(TimescaleSupport.OffGridAggregates, a => a.View == child);
        Assert.NotNull(IoHourlySampleCounts.ChildOf(TimescaleSupport.IoSuccessorOf(parent)!));
    }

    [Theory]
    [MemberData(nameof(Children))]
    public void EachChildIsCreatedAfterItsParent_AndKeepsItsParentsRetention(string parent, string child, int minute)
    {
        _ = minute;
        var parentPolicy = TimescaleSupport.RetentionPolicies.Single(p => p.Relation == parent);
        var childPolicy = TimescaleSupport.RetentionPolicies.Single(p => p.Relation == child);
        Assert.Equal(parentPolicy.DropAfter, childPolicy.DropAfter);
        Assert.Equal(new[] { child }, childPolicy.Coverage);
        Assert.DoesNotContain(child, parentPolicy.Coverage);

        /* The ensure sweep creates each frozen member in list order, so the parent precedes the child it is built from (#10226). */
        var frozen = TimescaleSupport.FrozenRollupAggregates.Select(a => a.View).ToList();
        Assert.True(frozen.IndexOf(parent) >= 0 && frozen.IndexOf(parent) < frozen.IndexOf(child), $"{parent} must precede {child} in FrozenRollupAggregates");
        Assert.Single(TimescaleSupport.FrozenRollupAggregates, a => a.View == child);
        Assert.DoesNotContain(child, TimescaleSupport.HourlyRefreshPhaseOrder);
        Assert.Equal(parent, TimescaleSupport.RefreshSourceRelationFor(TimescaleSupport.FrozenRollupAggregates.Single(a => a.View == child).CreateSql));
    }
}
