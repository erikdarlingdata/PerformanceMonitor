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

    [Theory]
    [MemberData(nameof(Children))]
    public void EachChildStartsAfterItsParentsRun_OnAMinuteNoRefreshOrCompressionTakes(string parent, string child, int minute)
    {
        Assert.Equal(child, IntervalHourlySampleCounts.ChildOf(parent));

        var parentMinute = TimescaleSupport.RefreshPhaseMinutesFor(parent);
        var parentRunEnd = parentMinute + (int)Math.Ceiling(TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds / 60.0);
        Assert.True(minute >= parentRunEnd, $"{child} starts at :{minute}, before its parent's run at :{parentMinute} can end by its recorded ceiling");
        Assert.True(minute < TimescaleSupport.HeaviestRefreshStartMinute, $"{child} starts at :{minute}, at or after the heaviest refresh");

        var gridMinutes = TimescaleSupport.HourlyRefreshPhaseOrder.Select(v => TimescaleSupport.RefreshPhaseMinutesFor(v)).ToArray();
        Assert.DoesNotContain(minute, gridMinutes);
        Assert.DoesNotContain(minute, TimescaleSupport.CompressionPhaseMinutes);
        Assert.Equal(1, new[] { IntervalHourlySampleCounts.QueryStatsRefreshMinute, IntervalHourlySampleCounts.ProcedureStatsRefreshMinute }.Count(m => m == minute));

        /* Nothing between the parent's run end and the child's minute is free, so the child takes the first free minute. */
        for (var earlier = parentRunEnd; earlier < minute; earlier++)
        {
            var taken = gridMinutes.Contains(earlier)
                || TimescaleSupport.CompressionPhaseMinutes.Contains(earlier)
                || (earlier == IntervalHourlySampleCounts.QueryStatsRefreshMinute && child != IntervalHourlySampleCounts.QueryStatsView);
            Assert.True(taken, $":{earlier} is free and earlier than {child}'s :{minute}");
        }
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

        /* The ensure sweep creates the hourly tier before the off-grid list, and the child is on the off-grid list only. */
        Assert.Contains(TimescaleSupport.HourlyAggregates, a => a.View == parent);
        Assert.Single(TimescaleSupport.OffGridAggregates, a => a.View == child);
        Assert.DoesNotContain(child, TimescaleSupport.HourlyRefreshPhaseOrder);
        Assert.Equal(parent, TimescaleSupport.RefreshSourceRelationFor(TimescaleSupport.OffGridAggregates.Single(a => a.View == child).CreateSql));
    }
}
