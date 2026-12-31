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
/// lookback the 28 days before it. The projected hours are SQL Server CPU only. Every series is deterministic and on UTC hours of the week.
/// </summary>
public sealed class PerfCastCeilingsEngineTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private const double Limit = 80.0;

    /// <summary>One unit of consumer CPU time in an hour, in milliseconds.</summary>
    private const double Unit = 1_000.0;

    private static bool IsWednesday14(DateTime hour) => hour.DayOfWeek == DayOfWeek.Wednesday && hour.Hour == 14;

    private static bool IsMonday10(DateTime hour) => hour.DayOfWeek == DayOfWeek.Monday && hour.Hour == 10;

    private static DateTime Utc(int month, int day, int hour) => new(2026, month, day, hour, 0, 0, DateTimeKind.Utc);

    private static List<CeilingHour> Lookahead(Func<DateTime, double> cpu) =>
        Enumerable.Range(0, 28 * 24).Select(i => AsOf.AddHours(i)).Select(h => new CeilingHour(h, cpu(h))).ToList();

    private static IEnumerable<DateTime> LookbackHours() => Enumerable.Range(0, 28 * 24).Select(i => AsOf.AddDays(-28).AddHours(i));

    /// <summary>A SQL Server CPU sample in every lookback hour <paramref name="when"/> picks, all of them when null.</summary>
    private static List<CeilingSplitHour> Split(Func<DateTime, (double Sql, double Other)> split, Func<DateTime, bool>? when = null) =>
        LookbackHours().Where(when ?? (_ => true)).Select(h =>
        {
            var (sql, other) = split(h);
            return new CeilingSplitHour(h, sql, other);
        }).ToList();

    /// <summary>A consumer using <paramref name="units"/> of CPU time in each lookback hour <paramref name="when"/> picks.</summary>
    private static IEnumerable<ConsumerHourSample> Consumer(string key, Func<DateTime, bool> when, double units) =>
        LookbackHours().Where(when).Select(h => new ConsumerHourSample(h, "query", key, key, units * Unit));

    private static CeilingsResult Compute(
        List<CeilingHour> hours, List<CeilingSplitHour> split, IEnumerable<ConsumerHourSample> consumers, double multiplier = 1.0,
        int shown = CeilingsEngine.DefaultConsumersShown) =>
        CeilingsEngine.Compute(new CeilingsRequest(hours, Limit, split, consumers.ToList(), multiplier, 28, ConsumersShown: shown));

    /// <summary>#10686: on sparse collection one small query can be all of the captured query CPU. With the CPU count known, its removal
    /// is of SQL Server's CPU time in the hour, not of the captured CPU alone, so it does not clear a crossing it barely explains. With the
    /// same rows and enough captured CPU to cover SQL Server's, it clears.</summary>
    [Fact]
    public void ASmallQueryOnSparseCoverageDoesNotClearTheCrossing()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 95.0 : 40.0);
        var split = Split(h => (IsWednesday14(h) ? 95.0 : 40.0, 5.0));

        /* 95% of 4 CPUs for an hour is 13,680,000 ms of SQL Server CPU: 1 s of captured query CPU explains under 0.01% of it. */
        var sparse = CeilingsEngine.Compute(new CeilingsRequest(
            hours, Limit, split, Samples("query", "0x01", IsWednesday14, 1000.0).ToList(), 1.0, 28, CpuCount: 4));
        var small = Assert.Single(sparse.Consumers);
        Assert.Equal(100.0, small.ShareOfConsumerCpuPercent);
        Assert.False(small.Clears);
        Assert.Equal(Utc(12, 2, 14), small.CrossingUtc);

        var covering = CeilingsEngine.Compute(new CeilingsRequest(
            hours, Limit, split, Samples("query", "0x01", IsWednesday14, 13_680_000.0).ToList(), 1.0, 28, CpuCount: 4));
        Assert.True(Assert.Single(covering.Consumers).Clears);
    }

    /// <summary>#10885: a lookback from 11-16 14:30 to an as_of of 11-30 14:30, so the Monday 14:00 hours at each end are half hours and
    /// 11-23 14:00 is whole. One matched hour at 95% of 8 CPUs, the only captured CPU one query's 3,000 s, and the 12-07 14:00 projected
    /// hour at 95%.</summary>
    private static CeilingsResult HalfHourBound(DateTime matched, bool window)
    {
        var start = new DateTime(2026, 11, 16, 14, 30, 0, DateTimeKind.Utc);
        var end = new DateTime(2026, 11, 30, 14, 30, 0, DateTimeKind.Utc);
        var hours = new List<CeilingHour> { new(Utc(12, 7, 13), 40.0), new(Utc(12, 7, 14), 95.0), new(Utc(12, 7, 15), 40.0) };
        return CeilingsEngine.Compute(new CeilingsRequest(
            hours, Limit, [new CeilingSplitHour(matched, 95.0, 5.0)], [new ConsumerHourSample(matched, "query", "0x01", "0x01", 3_000_000.0)],
            1.0, 7, CpuCount: 8, WindowStartUtc: window ? start : null, WindowEndUtc: window ? end : null));
    }

    /// <summary>#10885: the bound for a half hour is 95% of 8 CPUs for 30 minutes, 13,680 s, so removing the query leaves 95 x 10,680 /
    /// 13,680 = 74.2%, under the 80% limit, and it clears. A full hour's 27,360 s would leave 95 x 24,360 / 27,360 = 84.6%, which does not.
    /// The last hour [14:00, 14:30] and the first hour [14:30, 15:00) are each cut by the window.</summary>
    [Theory]
    [InlineData(30)]
    [InlineData(16)]
    public void AHalfHourAtAWindowEdgeBoundsSqlServerCpuTimeAtTheHalfHour(int day)
    {
        var result = HalfHourBound(Utc(11, day, 14), window: true);

        Assert.Equal(CeilingsEngine.StateCeilings, result.State);
        Assert.Equal(Utc(12, 7, 14), result.CrossingUtc);
        var query = Assert.Single(result.Consumers);
        Assert.True(query.Clears, query.Sentence);
        Assert.Null(query.CrossingUtc);
    }

    /// <summary>#10885: a whole hour inside the window, and the same half hour with no window given, each keep a full hour's 27,360 s, so
    /// the removal leaves 84.6% and the crossing stays at 12-07 14:00.</summary>
    [Theory]
    [InlineData(23, true)]
    [InlineData(30, false)]
    public void AWholeHourOrNoWindowKeepsAFullHourOfSqlServerCpuTime(int day, bool window)
    {
        var result = HalfHourBound(Utc(11, day, 14), window);

        Assert.Equal(Utc(12, 7, 14), result.CrossingUtc);
        var query = Assert.Single(result.Consumers);
        Assert.False(query.Clears, query.Sentence);
        Assert.Equal(Utc(12, 7, 14), query.CrossingUtc);
    }

    /// <summary>#10686: on an Azure SQL Database the split is of the database's CPU quota and the collector's placeholder 0 for other
    /// processes is not shown as a measured 0.</summary>
    [Fact]
    public void AnAzureSqlDatabaseSplitIsOfItsQuotaWithNoOtherProcessCpu()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 95.0 : 40.0);
        var split = Split(h => (IsWednesday14(h) ? 95.0 : 40.0, 0.0));

        var result = CeilingsEngine.Compute(new CeilingsRequest(
            hours, Limit, split, Samples("query", "0x01", IsWednesday14, 1000.0).ToList(), 1.0, 28, DatabaseQuota: true));

        var node = Assert.IsType<CeilingSplit>(result.Split);
        Assert.True(node.DatabaseQuota);
        Assert.Null(node.OtherProcessSharePercent);
        Assert.Equal("In the matched crossing hours the database uses 95.0% of its CPU quota. An Azure SQL Database reports no box or other-process CPU.", node.Sentence);
    }

    [Fact]
    public void CeilingNeverMovesACrossingEarlier()
    {
        /* Wednesday 14:00 is 78% in the first week, under the limit, and 95% after it, so the crossing is the second Wednesday.
           Monday 10:00 is 95% from the third week. */
        var hours = Lookahead(h =>
            IsWednesday14(h) ? (h < AsOf.AddDays(7) ? 78.0 : 95.0)
            : IsMonday10(h) && h >= AsOf.AddDays(14) ? 95.0
            : 50.0);
        var split = Split(_ => (60.0, 10.0));
        var consumers = Consumer("wednesday", IsWednesday14, 9.0)
            .Concat(Consumer("monday", IsMonday10, 9.0))
            .Concat(Consumer("both", h => IsWednesday14(h) || IsMonday10(h), 1.0));

        var result = Compute(hours, split, consumers);

        var crossing = Utc(12, 9, 14);
        Assert.Equal(CeilingsEngine.StateCeilings, result.State);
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
        Assert.Equal(Utc(12, 14, 10), wednesday.CrossingUtc);
        Assert.Equal("If this query cost nothing and the rest of the hour kept its shape, the crossing moves from 12-09 14:00 to 12-14 10:00 UTC.", wednesday.Sentence);
        Assert.Equal(crossing, result.Consumers.Single(c => c.Key == "monday").CrossingUtc);
        Assert.Equal("wednesday", result.Consumers[0].Key);
    }

    [Fact]
    public void OtherProcessCpuNeverChangesACeiling()
    {
        /* Other processes hold 85% of the box at Wednesday 14:00. The projection is SQL Server CPU only, so they neither block a ceiling
           nor lower an hour: the query holding six sevenths of the consumers' CPU clears the crossing, the other one does not. */
        var hours = Lookahead(h => IsWednesday14(h) ? 95.0 : 50.0);
        var split = Split(h => IsWednesday14(h) ? (10.0, 85.0) : (40.0, 10.0));
        var consumers = Consumer("most", IsWednesday14, 6.0).Concat(Consumer("rest", IsWednesday14, 1.0));

        var result = Compute(hours, split, consumers);

        var crossing = Utc(12, 2, 14);
        Assert.Equal(crossing, result.CrossingUtc);
        var most = result.Consumers.Single(c => c.Key == "most");
        Assert.True(most.Clears);
        Assert.Equal(85.7, most.ShareOfConsumerCpuPercent);
        var rest = result.Consumers.Single(c => c.Key == "rest");
        Assert.False(rest.Clears);
        Assert.Equal(crossing, rest.CrossingUtc);
        Assert.Equal(14.3, rest.ShareOfConsumerCpuPercent);
        Assert.NotNull(result.Split);
        Assert.Equal(10.0, result.Split!.SqlServerSharePercent);
        Assert.Equal(85.0, result.Split.OtherProcessSharePercent);
        Assert.True(result.Split.BoxBusier);
        Assert.Equal(
            "The limit is first reached at 12-02 14:00 UTC. If query most cost nothing and the rest of the hour kept its shape, the limit is not reached within 4 weeks. The box is busier than this SQL Server projection shows: other processes use 85.0% of it in the matched crossing hours.",
            result.Sentence);
    }

    [Fact]
    public void ConsumersComeFromTheCrossingHoursOfTheWeek()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        // Other processes are busy only at Wednesday 14:00, so the split over the crossing hours differs from the whole lookback's.
        var split = Split(h => IsWednesday14(h) ? (40.0, 40.0) : (40.0, 0.0));
        // The night query uses the most CPU over the lookback, but none of it at Wednesday 14:00. The peak query also runs on Fridays.
        var consumers = Consumer("night", h => h.DayOfWeek == DayOfWeek.Sunday && h.Hour == 3, 100.0)
            .Concat(Consumer("peak", IsWednesday14, 1.0))
            .Concat(Consumer("peak", h => h.DayOfWeek == DayOfWeek.Friday && h.Hour == 3, 1.0))
            .Concat(Consumer("other", IsWednesday14, 3.0));

        var result = Compute(hours, split, consumers);

        Assert.Equal(Utc(12, 2, 14), result.CrossingUtc);
        Assert.Equal(4, result.CrossingHours);
        Assert.DoesNotContain(result.Consumers, c => c.Key == "night");
        Assert.Equal(2, result.Consumers.Count);
        var peak = result.Consumers.Single(c => c.Key == "peak");
        // Only its four Wednesday 14:00 hours count: one unit of the four in each.
        Assert.Equal(4 * Unit, peak.CpuMs);
        Assert.Equal(25.0, peak.ShareOfConsumerCpuPercent);
        Assert.NotNull(result.Split);
        Assert.Equal(4, result.Split!.MatchedHours);
        Assert.Equal(40.0, result.Split.OtherProcessSharePercent);
    }

    [Fact]
    public void NoCrossingGivesNothingToRecommendAndNoList()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 79.9 : 50.0);
        var split = Split(_ => (40.0, 10.0));
        var consumers = Consumer("peak", IsWednesday14, 1.0);

        var result = Compute(hours, split, consumers, multiplier: 1.2);

        Assert.Equal(CeilingsEngine.StateNothingToRecommend, result.State);
        Assert.True(result.NothingToRecommend);
        Assert.Null(result.CrossingUtc);
        Assert.Equal(0, result.CrossingHours);
        Assert.Equal("No change needed for 1.2x queries within 4 weeks: the limit is not reached.", result.Sentence);
        Assert.Empty(result.Consumers);
        Assert.Null(result.Split);
    }

    [Fact]
    public void CrossingAtAMultiplierClearsWhenTheConsumerIsRemoved()
    {
        /* At 1.5x the projected SQL Server CPU at Wednesday 14:00 is 90%. Other processes hold 70.2% of the box in the lookback, but the
           projection carries none of it, so removing a query with a quarter of the consumers' CPU lowers the hour to 67.5% and clears it. */
        var hours = Lookahead(h => IsWednesday14(h) ? 90.0 : 40.0);
        var split = Split(h => IsWednesday14(h) ? (7.8, 70.2) : (30.0, 10.0));
        var consumers = Consumer("big", IsWednesday14, 25.0)
            .Concat(Consumer("small", IsWednesday14, 5.0))
            .Concat(Consumer("rest", IsWednesday14, 70.0));

        var result = Compute(hours, split, consumers, multiplier: 1.5);

        var crossing = Utc(12, 2, 14);
        Assert.Equal(CeilingsEngine.StateCeilings, result.State);
        Assert.Equal(crossing, result.CrossingUtc);
        var big = result.Consumers.Single(c => c.Key == "big");
        Assert.True(big.Clears, $"big moves the crossing to {big.CrossingUtc:o} instead of clearing it");
        Assert.Equal(25.0, big.ShareOfConsumerCpuPercent);
        Assert.Equal(crossing, result.Consumers.Single(c => c.Key == "small").CrossingUtc);
        Assert.Equal(70.2, result.Split!.OtherProcessSharePercent);
        Assert.True(result.Split.BoxBusier);
        Assert.DoesNotContain("tuning", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void DisjointWeeksLeaveAttributionUnknownAndClearNothing()
    {
        /* Monday 10:00 and Wednesday 14:00 are both 85%. Monday has consumer CPU and a SQL Server CPU sample in the same hours. Wednesday's
           consumer CPU is from 11-04 and its only SQL Server CPU sample from 11-11, so no Wednesday hour is matched. */
        var hours = Lookahead(h => IsWednesday14(h) || IsMonday10(h) ? 85.0 : 50.0);
        var split = Split(_ => (40.0, 10.0), h => IsMonday10(h) || h == Utc(11, 11, 14));
        var consumers = Consumer("q", h => IsMonday10(h) || h == Utc(11, 4, 14), 10.0);

        var result = Compute(hours, split, consumers);

        Assert.Equal(Utc(11, 30, 10), result.CrossingUtc);
        Assert.Equal(1, result.AttributionUnknownHoursOfWeek);
        var q = Assert.Single(result.Consumers);
        Assert.False(q.Clears, "q clears a crossing at an hour of the week with no matched hour");
        Assert.Equal(Utc(12, 2, 14), q.CrossingUtc);
        Assert.Equal(4 * 10.0 * Unit, q.CpuMs);
        Assert.Contains("1 of the 2 crossing hours of the week has no hour with both a SQL Server CPU sample and consumer CPU above zero, so attribution there is unknown and no ceiling lowers it.", result.Sentence, StringComparison.Ordinal);

        // With Wednesday the only crossing hour of the week, no consumer hour is matched at all.
        var wednesdayOnly = Compute(Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0), split, consumers);

        Assert.Equal(CeilingsEngine.StateConsumersNotCollected, wednesdayOnly.State);
        Assert.Equal(1, wednesdayOnly.AttributionUnknownHoursOfWeek);
        Assert.Empty(wednesdayOnly.Consumers);
        Assert.Equal(1, wednesdayOnly.Split!.MatchedHours);
    }

    [Fact]
    public void NonFiniteOrNoHoursIsProjectionUnavailable()
    {
        var split = Split(_ => (40.0, 10.0));
        var consumers = Consumer("peak", IsWednesday14, 1.0).ToList();

        foreach (var bad in new[] { double.NaN, double.PositiveInfinity })
        {
            var result = Compute(Lookahead(h => IsWednesday14(h) ? bad : 50.0), split, consumers);

            Assert.Equal(CeilingsEngine.StateProjectionUnavailable, result.State);
            Assert.False(result.NothingToRecommend);
            Assert.DoesNotContain("No change needed", result.Sentence, StringComparison.Ordinal);
            Assert.Empty(result.Consumers);
        }

        var none = Compute([], split, consumers);

        Assert.Equal(CeilingsEngine.StateProjectionUnavailable, none.State);
        Assert.False(none.NothingToRecommend);
    }

    [Fact]
    public void ZeroCapSaysHowManyWereLeftOff()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        var split = Split(_ => (40.0, 10.0));
        var consumers = Consumer("a", IsWednesday14, 1.0).Concat(Consumer("b", IsWednesday14, 1.0));

        var result = Compute(hours, split, consumers, shown: 0);

        Assert.Equal(CeilingsEngine.StateCeilings, result.State);
        Assert.Empty(result.Consumers);
        Assert.Equal(2, result.ConsumersLeftOff);
        Assert.Equal("The limit is first reached at 12-02 14:00 UTC. 2 of the 2 queries and procedures with a ceiling were left off the list, which shows 0.", result.Sentence);
    }

    [Fact]
    public void MeasuredZeroIsToldApartFromNotCollected()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        var split = Split(_ => (40.0, 10.0));

        var zero = Compute(hours, split, Consumer("a", IsWednesday14, 0.0).Concat(Consumer("b", IsWednesday14, 0.0)));

        Assert.Equal(CeilingsEngine.StateConsumersMeasuredZero, zero.State);
        Assert.Contains("measured zero", zero.Sentence, StringComparison.Ordinal);
        Assert.Empty(zero.Consumers);

        var none = Compute(hours, split, []);

        Assert.Equal(CeilingsEngine.StateConsumersNotCollected, none.State);
        Assert.Contains("No query or procedure CPU was collected", none.Sentence, StringComparison.Ordinal);
        Assert.Equal(1, none.AttributionUnknownHoursOfWeek);
    }

    [Fact]
    public void BusierBoxSentenceFromAQuarterOfTheBox()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        var consumers = Consumer("a", IsWednesday14, 1.0).ToList();

        var quarter = Compute(hours, Split(h => IsWednesday14(h) ? (40.0, 25.0) : (40.0, 0.0)), consumers);

        Assert.True(quarter.Split!.BoxBusier);
        Assert.EndsWith("The box is busier than this SQL Server projection shows: other processes use 25.0% of it in the matched crossing hours.", quarter.Sentence, StringComparison.Ordinal);

        var under = Compute(hours, Split(h => IsWednesday14(h) ? (40.0, 24.0) : (40.0, 0.0)), consumers);

        Assert.False(under.Split!.BoxBusier);
        Assert.Equal(24.0, under.Split.OtherProcessSharePercent);
        Assert.DoesNotContain("busier", under.Sentence, StringComparison.Ordinal);
    }

    /// <summary>A sample of <paramref name="kind"/> in each lookback hour <paramref name="when"/> picks, of <paramref name="ms"/> milliseconds.</summary>
    private static IEnumerable<ConsumerHourSample> Samples(string kind, string key, Func<DateTime, bool> when, double ms, bool rest = false) =>
        LookbackHours().Where(when).Select(h => new ConsumerHourSample(h, kind, key, key, ms, rest));

    [Fact]
    public void AProcedureShareIsOfProcedureCpuNotOfQueryCpuToo()
    {
        /* Wednesday 14:00 is 95% and all its work is two procedures, P1 30,000 ms and P2 70,000 ms. Their statements are 100,000 ms of query
           CPU, which already holds the procedures' CPU. P1's share is 30%, so removing it lowers the hour to 66.5% and clears it. Summing
           both kinds would give P1 15% and leave the hour at 80.75%. */
        var hours = Lookahead(h => IsWednesday14(h) ? 95.0 : 50.0);
        var split = Split(_ => (60.0, 10.0));
        var consumers = Samples("procedure", "db.dbo.P1", IsWednesday14, 30_000)
            .Concat(Samples("procedure", "db.dbo.P2", IsWednesday14, 70_000))
            .Concat(Samples("query", "0x01", IsWednesday14, 30_000))
            .Concat(Samples("query", "0x02", IsWednesday14, 70_000));

        var result = Compute(hours, split, consumers);

        var p1 = result.Consumers.Single(c => c.Key == "db.dbo.P1");
        Assert.Equal(30.0, p1.ShareOfConsumerCpuPercent);
        Assert.True(p1.Clears, $"P1 moves the crossing to {p1.CrossingUtc:o} instead of clearing it");
        Assert.Equal(30.0, result.Consumers.Single(c => c.Key == "0x01").ShareOfConsumerCpuPercent);
    }

    [Fact]
    public void TheRestOfAKindCountsInItsTotalAndIsNeverListed()
    {
        /* A bounded read lists one query by name and sends the rest of the query CPU in each hour as one rest sample. The rest is 70% of the
           hour's query CPU, so the listed query's share is 30%, it clears the 95% hour, and the rest is never listed. */
        var hours = Lookahead(h => IsWednesday14(h) ? 95.0 : 50.0);
        var split = Split(_ => (60.0, 10.0));
        var consumers = Samples("query", "0x01", IsWednesday14, 30_000)
            .Concat(Samples("query", "", IsWednesday14, 70_000, rest: true));

        var result = Compute(hours, split, consumers);

        var listed = Assert.Single(result.Consumers);
        Assert.Equal("0x01", listed.Key);
        Assert.Equal(30.0, listed.ShareOfConsumerCpuPercent);
        Assert.True(listed.Clears);
        Assert.Equal(0, result.ConsumersLeftOff);
    }

    [Fact]
    public void ANullOtherProcessPercentKeepsTheSqlServerSample()
    {
        /* On SQL Server on Linux other_process_cpu_utilization is NULL when SystemIdle is 0 (#1048). The hour is still a SQL Server CPU
           sample, so its consumers are matched, and the split says other-process CPU was not measured. */
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        var split = Split(_ => (60.0, double.NaN));
        var consumers = Consumer("a", IsWednesday14, 1.0);

        var result = Compute(hours, split, consumers);

        Assert.Equal(CeilingsEngine.StateCeilings, result.State);
        Assert.Equal(0, result.AttributionUnknownHoursOfWeek);
        Assert.Equal(4, result.Split!.MatchedHours);
        Assert.Null(result.Split.OtherProcessSharePercent);
        Assert.False(result.Split.BoxBusier);
        Assert.Equal("In the matched crossing hours SQL Server uses 60.0% of the box, and other-process CPU was not measured.", result.Split.Sentence);
    }

    [Fact]
    public void TheAnswerNamesTheTopConsumerAndGivesTheCrossingOnce()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        var split = Split(_ => (60.0, 10.0));
        var consumers = Consumer("0xAB", IsWednesday14, 9.0).Concat(Consumer("0xCD", IsWednesday14, 1.0));

        var result = Compute(hours, split, consumers);

        Assert.Equal(2, result.Sentence.Split("12-02 14:00 UTC").Length);
        Assert.Contains("0xAB", result.Sentence, StringComparison.Ordinal);
        Assert.Contains("not reached within 4 weeks", result.Sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void NotCollectedKeepsTheCrossingHoursSplitAndSaysEachSentenceOnce()
    {
        /* No consumer CPU at all. The crossing hours' own SQL Server CPU samples still give the split, other processes hold 30% of the box
           there, so the answer says the box is busier, once, and does not repeat that no hour is attributed. */
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        var split = Split(h => IsWednesday14(h) ? (50.0, 30.0) : (40.0, 0.0));

        var result = Compute(hours, split, []);

        Assert.Equal(CeilingsEngine.StateConsumersNotCollected, result.State);
        Assert.NotNull(result.Split);
        Assert.Equal(4, result.Split!.MatchedHours);
        Assert.True(result.Split.BoxBusier);
        Assert.Equal(
            "The limit is first reached at 12-02 14:00 UTC. No query or procedure CPU was collected in an hour with a SQL Server CPU sample at the crossing hours of the week, so no ceiling is given. The box is busier than this SQL Server projection shows: other processes use 30.0% of it in the crossing hours of the week.",
            result.Sentence);
    }

    [Fact]
    public void ALimitLookaheadOrMultiplierOutOfRangeIsProjectionUnavailable()
    {
        var hours = Lookahead(h => IsWednesday14(h) ? 85.0 : 50.0);
        var split = Split(_ => (60.0, 10.0));
        var consumers = Consumer("a", IsWednesday14, 1.0).ToList();
        var requests = new[]
        {
            new CeilingsRequest(hours, 0.0, split, consumers, 1.0, 28),
            new CeilingsRequest(hours, -5.0, split, consumers, 1.0, 28),
            new CeilingsRequest(hours, Limit, split, consumers, 1.0, 0),
            new CeilingsRequest(hours, Limit, split, consumers, 1.0, -1),
            new CeilingsRequest(hours, Limit, split, consumers, double.NaN, 28),
            new CeilingsRequest(hours, Limit, split, consumers, 0.0, 28),
        };

        foreach (var request in requests)
        {
            var result = CeilingsEngine.Compute(request);

            Assert.Equal(CeilingsEngine.StateProjectionUnavailable, result.State);
            Assert.DoesNotContain("weeks", result.Sentence, StringComparison.Ordinal);
            Assert.Empty(result.Consumers);
        }
    }

    [Fact]
    public void AMeasuredZeroHourOfTheWeekIsAttributionUnknown()
    {
        /* Monday 10:00 and Wednesday 14:00 both cross. The query has CPU at Monday 10:00 and measured zero at Wednesday 14:00, so nothing
           explains Wednesday's CPU and no ceiling lowers it: it is counted as attribution unknown. */
        var hours = Lookahead(h => IsWednesday14(h) || IsMonday10(h) ? 85.0 : 50.0);
        var split = Split(_ => (60.0, 10.0));
        var consumers = Consumer("q", IsMonday10, 10.0).Concat(Consumer("q", IsWednesday14, 0.0));

        var result = Compute(hours, split, consumers);

        Assert.Equal(CeilingsEngine.StateCeilings, result.State);
        Assert.Equal(1, result.AttributionUnknownHoursOfWeek);
        Assert.Contains("1 of the 2 crossing hours of the week has no hour with both a SQL Server CPU sample and consumer CPU above zero", result.Sentence, StringComparison.Ordinal);
        Assert.False(Assert.Single(result.Consumers).Clears);
    }

    /// <summary>#10536: the consumers ranked lower go last, and both groups keep their given order, whatever their ceilings. Each one is
    /// the same instance, so no ceiling, crossing, clears, CPU or share changes.</summary>
    [Fact]
    public void RankLowerLast_IsStable_InBothGroups()
    {
        static ConsumerCeiling C(string key, double cpuMs) =>
            new("query", key, key, cpuMs, cpuMs / 10, cpuMs > 50 ? null : new DateTime(2026, 12, 2, 14, 0, 0, DateTimeKind.Utc), cpuMs > 50, key);
        var consumers = new[] { C("a", 90), C("b", 80), C("c", 70), C("d", 60), C("e", 40), C("f", 30) };
        var lower = new HashSet<string>(StringComparer.Ordinal) { "a", "c", "f" };

        var ranked = CeilingsEngine.RankLowerLast(consumers, c => lower.Contains(c.Key));

        Assert.Equal(new[] { "b", "d", "e", "a", "c", "f" }, ranked.Select(c => c.Key).ToArray());
        Assert.All(ranked, c => Assert.Same(consumers.Single(o => o.Key == c.Key), c));
        Assert.Equal(consumers.Select(c => c.Key), CeilingsEngine.RankLowerLast(consumers, _ => false).Select(c => c.Key));
        Assert.Equal(consumers.Select(c => c.Key), CeilingsEngine.RankLowerLast(consumers, _ => true).Select(c => c.Key));
        Assert.Empty(CeilingsEngine.RankLowerLast([], _ => true));
    }
}
