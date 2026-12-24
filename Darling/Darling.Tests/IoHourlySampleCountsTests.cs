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
/// The schedule and retention of the V331 hourly sample-count children of the io hourlies (#10226, <see cref="IoHourlySampleCounts"/>), the io siblings of the
/// V323 children: each child starts on a minute after its parent's grid slot and the light refresh ceiling, before the compression band, on a minute no grid
/// refresh, compression policy or other sample-count child (interval or io) takes, and keeps its parent's retention. The rung's text, its probe mark and its
/// registration beside the interval children are pinned here too.
/// </summary>
public sealed class IoHourlySampleCountsTests
{
    public static TheoryData<string, string, int> Children => new()
    {
        { TimescaleSupport.QueryStatsIoHourlyView, IoHourlySampleCounts.QueryStatsView, IoHourlySampleCounts.QueryStatsRefreshMinute },
        { TimescaleSupport.ProcedureStatsIoHourlyView, IoHourlySampleCounts.ProcedureStatsView, IoHourlySampleCounts.ProcedureStatsRefreshMinute },
    };

    private static readonly int[] IntervalChildMinutes =
    {
        IntervalHourlySampleCounts.QueryStatsRefreshMinute,
        IntervalHourlySampleCounts.ProcedureStatsRefreshMinute,
    };

    [Theory]
    [MemberData(nameof(Children))]
    public void EachChildStartsAfterItsParentsRun_OnAMinuteNoRefreshCompressionOrIntervalChildTakes(string parent, string child, int minute)
    {
        Assert.Equal(child, IoHourlySampleCounts.ChildOf(parent));

        var parentMinute = TimescaleSupport.RefreshPhaseMinutesFor(parent);
        var parentRunEnd = parentMinute + (int)Math.Ceiling(TimescaleSupport.OtherHourlyRefreshObservedCeilingSeconds / 60.0);
        Assert.True(minute >= parentRunEnd, $"{child} starts at :{minute}, before its parent's run at :{parentMinute} can end by its recorded ceiling");
        Assert.True(minute < TimescaleSupport.CompressionPhaseMinutes.Min(), $"{child} starts at :{minute}, inside the compression band");

        var gridMinutes = TimescaleSupport.HourlyRefreshPhaseOrder.Select(v => TimescaleSupport.RefreshPhaseMinutesFor(v)).ToArray();
        Assert.DoesNotContain(minute, gridMinutes);
        Assert.DoesNotContain(minute, TimescaleSupport.CompressionPhaseMinutes);
        Assert.DoesNotContain(minute, IntervalChildMinutes);

        /* Nothing between the parent's run end and the child's minute is free, so the child takes the first free minute. The minute right after the light band
           is free on purpose (#12769): the procedure child stays on the :11 that existing stores already have, because nothing moves a stored child's policy. */
        for (var earlier = parentRunEnd; earlier < minute; earlier++)
        {
            var taken = gridMinutes.Contains(earlier)
                || earlier == TimescaleSupport.LightHourlyRefreshCount
                || TimescaleSupport.CompressionPhaseMinutes.Contains(earlier)
                || IntervalChildMinutes.Contains(earlier);
            Assert.True(taken, $":{earlier} is free and earlier than {child}'s :{minute}");
        }
    }

    [Fact]
    public void TheProcedureChildSitsInTheGapBeforeTheHeaviestRefresh_AndTheQueryChildInsideItsWindowAfterItsParent()
    {
        /* The procedure child follows its parent's light-band minute into the first minute free after the band, as it always has. The query child follows its parent,
           which the end offset of #11477 moved out of the light band to the first minute after the heaviest refresh's recorded run, so it sits inside the heaviest
           refresh's window (which the compression grid excludes whole) and before the compression band. */
        Assert.True(IoHourlySampleCounts.ProcedureStatsRefreshMinute < TimescaleSupport.HeaviestRefreshStartMinute);
        Assert.True(IoHourlySampleCounts.ProcedureStatsRefreshMinute >= TimescaleSupport.LightHourlyRefreshCount, "the light band's minutes are the grid's");

        var heaviestWindowEnd = TimescaleSupport.HeaviestRefreshStartMinute + TimescaleSupport.HeaviestRefreshWindowMinutes;
        Assert.True(IoHourlySampleCounts.QueryStatsRefreshMinute > TimescaleSupport.RefreshPhaseMinutesFor(TimescaleSupport.QueryStatsIoHourlyView));
        Assert.True(IoHourlySampleCounts.QueryStatsRefreshMinute >= TimescaleSupport.HeaviestRefreshStartMinute);
        Assert.True(IoHourlySampleCounts.QueryStatsRefreshMinute < heaviestWindowEnd, "the query child is inside the heaviest refresh's window");

        Assert.NotEqual(IoHourlySampleCounts.ProcedureStatsRefreshMinute, IoHourlySampleCounts.QueryStatsRefreshMinute);
        Assert.NotEqual(IoHourlySampleCounts.QueryStatsView, IoHourlySampleCounts.ProcedureStatsView);
        Assert.NotEqual(TimescaleSupport.QueryStatsIoHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView);
        Assert.Equal(2, IoHourlySampleCounts.Pairs.Select(p => p.Parent).Distinct().Count());
        Assert.Equal(2, IoHourlySampleCounts.Pairs.Select(p => p.Child).Distinct().Count());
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

    [Theory]
    [MemberData(nameof(Children))]
    public void EachChildMirrorsTheIntervalChild_OverTheIoHourly(string parent, string child, int minute)
    {
        _ = minute;
        var interval = TimescaleSupport.IntervalHourlyOf(parent)!;
        var intervalChild = IntervalHourlySampleCounts.ChildOf(interval)!;
        Assert.Equal(parent, TimescaleSupport.IoSuccessorOf(interval));

        var intervalCreate = IntervalHourlySampleCounts.Pairs.Single(p => p.Child == intervalChild).CreateSql;
        var ioCreate = IoHourlySampleCounts.Pairs.Single(p => p.Child == child).CreateSql;

        /* The same statement over the io hourly: only the child's name and the parent's change, so the columns, the grouping and the options are the interval child's. */
        Assert.Equal(
            intervalCreate.Replace(intervalChild, child, StringComparison.Ordinal).Replace($"collect.{interval}", $"collect.{parent}", StringComparison.Ordinal),
            ioCreate);
        Assert.Contains("WITH NO DATA", ioCreate, StringComparison.Ordinal);
        Assert.Contains("timescaledb.materialized_only = true", ioCreate, StringComparison.Ordinal);
    }

    [Fact]
    public void TheRungCreatesEachChildOnlyWhereItsParentIsAContinuousAggregate_AndTheProbeMarkNamesBoth()
    {
        Assert.Equal(331, IoHourlySampleCounts.Version);
        Assert.Contains(PgMigrations.Scripts, m => m.Version == IoHourlySampleCounts.Version && m.Name == "io-hourly-sample-counts" && m.Sql == IoHourlySampleCounts.MigrationSql);

        foreach (var (parent, child, createSql) in IoHourlySampleCounts.Pairs)
        {
            Assert.Contains($"view_name = ''{parent}''", IoHourlySampleCounts.MigrationSql, StringComparison.Ordinal);
            Assert.Contains(createSql.Replace("'", "''", StringComparison.Ordinal), IoHourlySampleCounts.MigrationSql, StringComparison.Ordinal);
            Assert.Contains($"to_regclass('collect.{parent}') IS NULL OR to_regclass('collect.{child}') IS NOT NULL", IoHourlySampleCounts.ProbeSentinelSql, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("interval", IoHourlySampleCounts.MigrationSql, StringComparison.Ordinal);
        Assert.DoesNotContain("interval_hour", IoHourlySampleCounts.ProbeSentinelSql, StringComparison.Ordinal);
    }
}
