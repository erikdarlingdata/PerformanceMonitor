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
/// V330 (#10222), the parts that need no store: the retention floor against whole-day partitions for every retention length and every time of day, and the
/// bound the legacy table's CHECK carries.
/// </summary>
public sealed class QueryStoreRollupPartitionsTests
{
    /* The settings the drop depends on: the retention length in days (QueryStoreIntervalPartitions.WideHorizonDays is the production value) and the
       time of day the floor is read at (QueryStoreIntervalWide.PurgeEdgeMargin is applied inside FloorHour). Every pair of a length and a time of day is covered. */
    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    [InlineData(QueryStoreIntervalPartitions.WideHorizonDays)]
    [InlineData(30)]
    public void TheExpiredDays_AreExactlyTheDaysWhollyAtOrBelowTheFloor_ForEveryTimeOfDay(int retentionDays)
    {
        for (var minuteOfDay = 0; minuteOfDay < 24 * 60; minuteOfDay += 7)
        {
            var now = new DateTime(2026, 12, 20, 0, 0, 0, DateTimeKind.Unspecified).AddMinutes(minuteOfDay);
            var floor = QueryStoreComposeStamp.FloorHour(now, retentionDays);
            var firstDay = floor.Date.AddDays(-4);
            var partitions = Enumerable.Range(0, 10)
                .Select(i => firstDay.AddDays(i))
                .Select(day => new QueryStoreIntervalPartitions.PartitionInfo($"collect.t_p{day:yyyyMMdd}", false, day, day.AddDays(1), false))
                .ToList();
            partitions.Add(new QueryStoreIntervalPartitions.PartitionInfo("collect.t_default", true, null, null, false));

            var expired = QueryStoreIntervalPartitions.ExpiredPartitions(partitions, floor);

            /* Every expired day ends at or before the floor, and every day that ends at or before it is expired. */
            Assert.All(expired, p => Assert.True(p.Upper <= floor));
            Assert.Equal(partitions.Count(p => !p.IsDefault && p.Upper <= floor), expired.Count);

            /* The day that holds the floor is never expired, unless the floor is exactly its end (midnight), when it is the day before's end. */
            Assert.DoesNotContain(expired, p => p.Lower <= floor && floor < p.Upper);
            Assert.DoesNotContain(expired, p => p.IsDefault);
        }
    }

    [Fact]
    public void TheLegacyBound_ReadsBackFromTheCheckDefinition_ForEveryTable()
    {
        foreach (var table in QueryStoreRollupPartitions.All)
        {
            var bound = new DateTime(2026, 12, 13, 0, 0, 0, DateTimeKind.Unspecified);
            Assert.Equal(bound, QueryStoreRollupPartitions.ParseCheckBound(table, $"CHECK (({table.TimeColumn} < '2026-12-13 00:00:00'::timestamp without time zone))"));
            Assert.Null(QueryStoreRollupPartitions.ParseCheckBound(table, "CHECK ((other_column < '2026-12-13 00:00:00'::timestamp without time zone))"));
            Assert.Null(QueryStoreRollupPartitions.ParseCheckBound(table, null));
        }
    }

    [Fact]
    public void TheBound_IsArmedDaysAhead_AndAnArmedBoundThatIsNearIsArmedAgain()
    {
        var now = new DateTime(2026, 12, 10, 10, 30, 0, DateTimeKind.Unspecified);
        var s = QueryStoreRollupPartitions.ArmBound(now);
        Assert.Equal(new DateTime(2026, 12, 10, 0, 0, 0, DateTimeKind.Unspecified).AddDays(QueryStoreRollupPartitions.ArmDays), s);
        Assert.False(QueryStoreRollupPartitions.ShouldReArm(s, now));
        Assert.True(QueryStoreRollupPartitions.ShouldReArm(s, s.AddHours(-1)));
        Assert.True(QueryStoreRollupPartitions.ShouldReArm(s, s.AddHours(1)));
    }

    [Fact]
    public void EachTable_NamesItsDayPartitionByTheDay_AndItsOtherPartitionsByTheTable()
    {
        var day = new DateTime(2026, 12, 3, 0, 0, 0, DateTimeKind.Unspecified);
        Assert.Equal("collect.query_store_hash_hourly_p20261203", QueryStoreRollupPartitions.HashHourly.DayPartition(day));
        Assert.Equal("collect.query_store_hash_hourly_legacy", QueryStoreRollupPartitions.HashHourly.Legacy);
        Assert.Equal("collect.query_store_hash_hourly_default", QueryStoreRollupPartitions.HashHourly.Default);
        Assert.Equal(new[] { "collection_time", "collection_time", "hour", "hour" }, QueryStoreRollupPartitions.All.Select(t => t.TimeColumn).ToArray());
        Assert.Equal(4, QueryStoreRollupPartitions.All.Select(t => t.Name).Distinct(StringComparer.Ordinal).Count());
    }

    /* The rollup upkeep reports the interval upkeep's ANALYZE steps in its own outcome type. Every member of one enum has a member of the other with the
       same name, and the mapping keeps the detail and the count. */
    [Fact]
    public void EveryIntervalOutcome_MapsToTheRollupOutcomeOfTheSameName()
    {
        var intervalOutcomes = Enum.GetValues<QueryStoreIntervalPartitions.StepOutcome>();
        Assert.Equal(Enum.GetValues<QueryStoreRollupPartitions.StepOutcome>().Length, intervalOutcomes.Length);
        foreach (var outcome in intervalOutcomes)
        {
            var mapped = QueryStoreRollupPartitions.FromInterval(new QueryStoreIntervalPartitions.StepResult(outcome, "detail", 7));
            Assert.Equal(outcome.ToString(), mapped.Outcome.ToString());
            Assert.Equal("detail", mapped.Detail);
            Assert.Equal(7, mapped.Count);
        }
    }
}
