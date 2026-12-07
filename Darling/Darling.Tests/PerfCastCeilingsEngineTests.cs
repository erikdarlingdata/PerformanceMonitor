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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10533: the PerfCast v2 ceilings engine on seeded hours. The lookahead is the 28 days from <see cref="AsOf"/>, a Monday, and the
/// lookback the 28 days before it. Every series is deterministic and on UTC hours of the week.
/// </summary>
public sealed class PerfCastCeilingsEngineTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private const double Limit = 80.0;
    private const int CpuCount = 4;

    private static bool IsWednesday14(DateTime hour) => hour.DayOfWeek == DayOfWeek.Wednesday && hour.Hour == 14;

    private static bool IsMonday10(DateTime hour) => hour.DayOfWeek == DayOfWeek.Monday && hour.Hour == 10;

    private static List<CeilingHour> Lookahead(Func<DateTime, double> cpu) =>
        Enumerable.Range(0, 28 * 24).Select(i => AsOf.AddHours(i)).Select(h => new CeilingHour(h, cpu(h))).ToList();

    private static IEnumerable<DateTime> LookbackHours() => Enumerable.Range(0, 28 * 24).Select(i => AsOf.AddDays(-28).AddHours(i));

    /// <summary>The SQL Server CPU time of one hour at <paramref name="sqlPercent"/> of <see cref="CpuCount"/> CPUs.</summary>
    private static double SqlMs(double sqlPercent) => sqlPercent / 100.0 * CpuCount * 3_600_000.0;

    private static List<CeilingSplitHour> Split(Func<DateTime, (double Sql, double Other)> split) =>
        LookbackHours().Select(h =>
        {
            var (sql, other) = split(h);
            return new CeilingSplitHour(h, sql, other, SqlMs(sql));
        }).ToList();

    /// <summary>A consumer using <paramref name="shareOfSql"/> of the SQL Server CPU time in each lookback hour <paramref name="when"/> picks.</summary>
    private static IEnumerable<ConsumerHourSample> Consumer(string key, Func<DateTime, bool> when, double sqlPercent, double shareOfSql) =>
        LookbackHours().Where(when).Select(h => new ConsumerHourSample(h, "query", key, "query " + key, SqlMs(sqlPercent) * shareOfSql));

    private static CeilingsResult Compute(
        List<CeilingHour> hours, List<CeilingSplitHour> split, IEnumerable<ConsumerHourSample> consumers, double multiplier = 1.0) =>
        CeilingsEngine.Compute(new CeilingsRequest(hours, Limit, split, consumers.ToList(), multiplier, 28));

    [Fact]
    public void CeilingNeverMovesACrossingEarlier()
    {
        /* Wednesday 14:00 is 78% in the first week, under the limit, and 85% after it, so the crossing is the second Wednesday.
           Monday 10:00 is 90% from the third week. */
        var hours = Lookahead(h =>
            IsWednesday14(h) ? (h < AsOf.AddDays(7) ? 78.0 : 85.0)
            : IsMonday10(h) && h >= AsOf.AddDays(14) ? 90.0
            : 50.0);
        var split = Split(_ => (60.0, 10.0));
        var consumers = Consumer("wednesday", IsWednesday14, 60.0, 0.5)
            .Concat(Consumer("monday", IsMonday10, 60.0, 0.5))
            .Concat(Consumer("both", h => IsWednesday14(h) || IsMonday10(h), 60.0, 0.1));

        var result = Compute(hours, split, consumers);

        var crossing = new DateTime(2026, 12, 9, 14, 0, 0, DateTimeKind.Utc);
        Assert.False(result.NothingToRecommend);
        Assert.Equal(crossing, result.CrossingUtc);
        Assert.Equal(3, result.Consumers.Count);
        foreach (var ceiling in result.Consumers)
        {
            Assert.True(ceiling.CrossingUtc is null || ceiling.CrossingUtc >= crossing,
                $"{ceiling.Key} moves the crossing to {ceiling.CrossingUtc:o}, before {crossing:o}");
        }

        // Removing the Wednesday query moves the crossing to the third Monday, the Monday query leaves it where it is.
        var wednesday = result.Consumers.Single(c => c.Key == "wednesday");
        Assert.Equal(new DateTime(2026, 12, 14, 10, 0, 0, DateTimeKind.Utc), wednesday.CrossingUtc);
        Assert.Equal("If this query cost nothing, the crossing moves from 12-09 14:00 to 12-14 10:00 UTC.", wednesday.Sentence);
        Assert.Equal(crossing, result.Consumers.Single(c => c.Key == "monday").CrossingUtc);
        Assert.Equal("wednesday", result.Consumers[0].Key);
    }

    [Fact]
    public void RemovingAllSqlServerCpuLeavesTheOtherProcessFloor()
    {
        /* Wednesday 14:00 is 95%, of which SQL Server is 10 points and other processes 85, so the other processes alone reach the limit. */
        var hours = Lookahead(h => IsWednesday14(h) ? 95.0 : 50.0);
        var split = Split(h => IsWednesday14(h) ? (10.0, 85.0) : (40.0, 10.0));
        // A consumer that reports three times the SQL Server CPU time is still at most all of it.
        var consumers = Consumer("everything", IsWednesday14, 10.0, 3.0)
            .Concat(Consumer("half", IsWednesday14, 10.0, 0.5));

        var result = Compute(hours, split, consumers);

        var crossing = new DateTime(2026, 12, 2, 14, 0, 0, DateTimeKind.Utc);
        Assert.Equal(crossing, result.CrossingUtc);
        Assert.NotNull(result.Split);
        Assert.Equal(crossing, result.Split!.FloorCrossingUtc);
        Assert.Equal(89.5, result.Split.OtherProcessSharePercent);
        Assert.StartsWith("Other processes alone reach the limit at 12-02 14:00 UTC, so no SQL Server tuning clears it.", result.Sentence);
        Assert.Equal(2, result.Consumers.Count);
        foreach (var ceiling in result.Consumers)
        {
            Assert.False(ceiling.Clears, $"{ceiling.Key} clears a crossing the other processes alone reach");
            Assert.Equal(crossing, ceiling.CrossingUtc);
        }

        Assert.Equal(100.0, result.Consumers.Single(c => c.Key == "everything").ShareOfSqlServerCpuPercent);
    }

    [Fact]
    public void ConsumersComeFromTheCrossingHoursOfTheWeek()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        // Other processes are busy only at Wednesday 14:00, so the split over the crossing hours differs from the whole lookback's.
        var split = Split(h => IsWednesday14(h) ? (40.0, 40.0) : (40.0, 0.0));
        // The night query uses the most CPU over the lookback, but none of it at Wednesday 14:00.
        var consumers = Consumer("night", h => h.DayOfWeek == DayOfWeek.Sunday && h.Hour == 3, 40.0, 1.0)
            .Concat(Consumer("peak", IsWednesday14, 40.0, 0.25))
            .Concat(Consumer("peak", h => h.DayOfWeek == DayOfWeek.Friday, 40.0, 0.25));

        var result = Compute(hours, split, consumers);

        Assert.Equal(new DateTime(2026, 12, 2, 14, 0, 0, DateTimeKind.Utc), result.CrossingUtc);
        Assert.Equal(4, result.CrossingHours);
        var listed = Assert.Single(result.Consumers);
        Assert.Equal("peak", listed.Key);
        // Only its four Wednesday 14:00 hours count: a quarter of 40% of 4 CPUs for an hour, four times.
        Assert.Equal(4 * SqlMs(40.0) * 0.25, listed.CpuMs);
        Assert.Equal(25.0, listed.ShareOfSqlServerCpuPercent);
        Assert.NotNull(result.Split);
        Assert.Equal(4, result.Split!.SplitHours);
        Assert.Equal(50.0, result.Split.OtherProcessSharePercent);
    }

    [Fact]
    public void NoCrossingGivesNothingToRecommendAndNoList()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 79.9 : 50.0);
        var split = Split(_ => (40.0, 10.0));
        var consumers = Consumer("peak", IsWednesday14, 40.0, 0.5);

        var result = Compute(hours, split, consumers, multiplier: 1.2);

        Assert.True(result.NothingToRecommend);
        Assert.Null(result.CrossingUtc);
        Assert.Equal(0, result.CrossingHours);
        Assert.Equal("No change needed for 1.2x queries within 4 weeks: the limit is not reached.", result.Sentence);
        Assert.Empty(result.Consumers);
        Assert.Null(result.Split);
    }
}
