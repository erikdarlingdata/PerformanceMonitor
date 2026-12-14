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
using System.Threading.Tasks;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10789: the Store Growth judgment on day sizes that are the mean of each day's hourly samples. Each fact builds a synthetic hourly series,
/// averages it per day over the same windows the store read groups by (the 24 hours ending at each anchor), and judges it.
/// </summary>
public sealed class StoreGrowthJudgeTests
{
    private const long Gb = 1024L * 1024 * 1024;
    private const int Days = StoreGrowthJudge.BaselineDays + 2;

    /// <summary>The day sizes of an hourly series: day k is every hour from 24k to 24k + 23 hours before the newest sample, as the read's
    /// window after the anchor before and up to the anchor. <paramref name="bytesHoursAgo"/> returns null for an hour with no sample.</summary>
    private static long?[] DaySizes(Func<int, double?> bytesHoursAgo)
    {
        var sizes = new long?[Days];
        for (var k = 0; k < Days; k++)
        {
            var sum = 0.0;
            var samples = 0;
            for (var h = 24 * k; h < 24 * (k + 1); h++)
            {
                if (bytesHoursAgo(h) is double bytes)
                {
                    sum += bytes;
                    samples++;
                }
            }

            sizes[k] = samples == 0 ? null : StoreGrowthJudge.DaySize(sum / samples, samples);
        }

        return sizes;
    }

    /// <summary>A compressed table's sawtooth: it climbs 0.6 GB an hour and a compression drops it by 3 GB every 6 hours.</summary>
    private static double Tooth(int hoursAgo) => (5 - hoursAgo % 6) * 0.6 * Gb;

    private static StoreGrowthLine? JudgeObject(Func<int, double?> bytesHoursAgo) =>
        StoreGrowthJudge.Judge(new StoreGrowthSeries("query_store_stats", false, DaySizes(bytesHoursAgo)), floorGb: 2);

    [Fact]
    public void ASawtoothThatClimbsAndDropsSeveralTimesADay_WithNoNetGrowth_DoesNotFire()
    {
        /* Four teeth a day, and on some days a compression runs late, so that day's mean sits a tooth higher. Day 0 is 2.5 GB above the day
           before, but no higher than a late day earlier in the window, and the table has not grown over the 16 days. */
        var lateGb = new[] { 2.5, 0, 2.6, 0, 0, 2.4, 0, 0, 0, 2.7, 0, 0, 2.5, 0, 0, 0 };
        var line = JudgeObject(h => 20.0 * Gb + Tooth(h) + lateGb[h / 24] * Gb);

        Assert.NotNull(line);
        Assert.True(line.GrowthBytes >= 2 * Gb, $"the last day grew {line.GrowthBytes} bytes");
        Assert.Equal((long?)0, line.BaselineBytes);
        Assert.False(line.Crossed);
    }

    [Fact]
    public void ATableThatDoublesOverTwentyFourHours_Fires()
    {
        /* The same sawtooth on 20 GB for 15 days, then the table grows by its own size over the last 24 hours. */
        var line = JudgeObject(h => 20.0 * Gb * (h < 24 ? 1 + (24 - h) / 24.0 : 1) + Tooth(h));

        Assert.NotNull(line);
        Assert.True(line.Crossed);
        Assert.True(line.GrowthBytes >= 10 * Gb, $"the last day grew {line.GrowthBytes} bytes");
    }

    [Fact]
    public void ASteadyGrowerAtItsUsualRate_DoesNotFire()
    {
        /* 2.5 GB a day for 16 days, over the floor and at a new high every day, but at its own typical day. */
        var line = JudgeObject(h => 100.0 * Gb - 2.5 * Gb * h / 24.0 + Tooth(h));

        Assert.NotNull(line);
        Assert.True(line.GrowthBytes >= 2 * Gb, $"the last day grew {line.GrowthBytes} bytes");
        Assert.InRange(line.BaselineBytes!.Value, (long)(2.4 * Gb), (long)(2.6 * Gb));
        Assert.False(line.Crossed);
    }

    [Fact]
    public void ADayWithFewerThanTwelveSamples_IsMissing_AndTwelveIsEnough()
    {
        /* The doubling table, with the day before the last thinned to 11 of its 24 hourly samples, then to 12. */
        static double? Doubling(int h) => 20.0 * Gb * (h < 24 ? 1 + (24 - h) / 24.0 : 1) + Tooth(h);
        var eleven = DaySizes(h => h is >= 24 and < 37 ? null : Doubling(h));
        var twelve = DaySizes(h => h is >= 24 and < 36 ? null : Doubling(h));

        Assert.Null(eleven[1]);
        Assert.Null(StoreGrowthJudge.Judge(new StoreGrowthSeries("query_stats", false, eleven), floorGb: 2));
        Assert.NotNull(twelve[1]);
        Assert.True(StoreGrowthJudge.Judge(new StoreGrowthSeries("query_stats", false, twelve), floorGb: 2)?.Crossed);
    }

    [Fact]
    public void TheTypicalDay_IsTheSignedMedian_NotTheMedianWithShrinkingDaysAsZero()
    {
        /* Seven days that shrink by 4 GB and seven that grow by 2 GB: the signed median is -1 GB, floored at 0. Counting each shrinking day
           as 0 would give a median of 1 GB. */
        var sizes = new long?[Days];
        sizes[Days - 1] = 200 * Gb;
        for (var day = Days - 2; day >= 0; day--)
        {
            sizes[day] = sizes[day + 1] + (day % 2 == 0 ? 2 * Gb : -4 * Gb);
        }

        Assert.Equal((long?)0, StoreGrowthJudge.Baseline(sizes));
    }

    /// <summary>Day sizes at <paramref name="hoursAfter"/> hours after an event, from a series given in hours after that event.</summary>
    private static long?[] DaySizesAt(int hoursAfter, Func<int, double> bytesAtHour) => DaySizes(h => bytesAtHour(hoursAfter - h));

    /// <summary>The last day's rise at <paramref name="hoursAfter"/> hours after an event, as the read takes it: the mean of the newest
    /// <see cref="StoreGrowthJudge.RiseHours"/> hours up to the newest sample less the mean of the same hours a day before, without the
    /// hours <paramref name="missing"/> names.</summary>
    private static long? LastDayRiseAt(int hoursAfter, Func<int, double> bytesAtHour, Func<int, bool>? missing = null)
    {
        double last = 0, before = 0;
        long lastSamples = 0, beforeSamples = 0;
        for (var h = 0; h < StoreGrowthJudge.RiseHours; h++)
        {
            if (missing?.Invoke(hoursAfter - h) != true)
            {
                last += bytesAtHour(hoursAfter - h);
                lastSamples++;
            }

            if (missing?.Invoke(hoursAfter - 24 - h) != true)
            {
                before += bytesAtHour(hoursAfter - 24 - h);
                beforeSamples++;
            }
        }

        return StoreGrowthJudge.LastDayRise(
            lastSamples > 0 ? last / lastSamples : null, lastSamples, beforeSamples > 0 ? before / beforeSamples : null, beforeSamples);
    }

    /// <summary>One series at <paramref name="hoursAfter"/> hours after an event, with its day sizes and its last day's rise, as the read gives it.</summary>
    private static StoreGrowthSeries SeriesAt(string name, bool isStore, int hoursAfter, Func<int, double> bytesAtHour) =>
        new(name, isStore, DaySizesAt(hoursAfter, bytesAtHour), LastDayRiseAt(hoursAfter, bytesAtHour));

    /// <summary>A line that climbs by <paramref name="gb"/> through each day and drops it at <paramref name="phase"/>, as a compressed table does
    /// once a day. Its day means carry none of it.</summary>
    private static double DailyTooth(int hour, int phase, double gb) => gb * Gb * (((hour - phase) % 24 + 24) % 24) / 24.0;

    private static StoreGrowthReading ReadingAt(int hoursAfter, Func<int, double> objectBytes, Func<int, double> storeBytes) =>
        new(new List<StoreGrowthSeries>
        {
            SeriesAt("store", true, hoursAfter, storeBytes),
            SeriesAt("query_stats", false, hoursAfter, objectBytes),
        });

    [Fact]
    public async Task OneStepInSize_PagesOnce_AndResolvesOnceTheGrowthIsBackToUsual()
    {
        /* #10789: a table on 1.2 GB a day takes a 20 GB step in one hour (a bulk load, a backfill). The day mean takes the step in over 24
           hours, so the growth climbs from under 4 GB to 21 GB. Checked hourly for 48 hours: one alert and one resolution. */
        static double Table(int hour) => 100.0 * Gb + 1.2 * Gb * hour / 24.0 + (hour >= 0 ? 20.0 * Gb : 0);
        static double Store(int hour) => 400.0 * Gb + 2.0 * Gb * hour / 24.0 + Table(hour);
        var ct = TestContext.Current.CancellationToken;
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        var start = h.Now;

        for (var hour = 0; hour < 48; hour++)
        {
            h.Now = start.AddHours(hour);
            await e.ApplyStoreGrowthAsync(ReadingAt(hour, Table, Store), null, ct);
        }

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal("Store Growth", fired.MetricName);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("Store Growth Resolved", resolution.MetricName);
    }

    [Fact]
    public async Task OneStepInSize_ThePageSaysTheDayMeanIsStillTakingItIn_AndGivesNoDaysUntilFull()
    {
        /* #10868: the same 20 GB step on a 1.2 GB a day table, with the store volume's free space known. The one page comes while the day
           mean holds a few hours of the step, so a days-until-full figure from that growth would count from a part of the step. */
        static double Table(int hour) => 100.0 * Gb + 1.2 * Gb * hour / 24.0 + (hour >= 0 ? 20.0 * Gb : 0);
        static double Store(int hour) => 400.0 * Gb + 2.0 * Gb * hour / 24.0 + Table(hour);
        var ct = TestContext.Current.CancellationToken;
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        var start = h.Now;

        for (var hour = 0; hour < 48; hour++)
        {
            h.Now = start.AddHours(hour);
            await e.ApplyStoreGrowthAsync(ReadingAt(hour, Table, Store), 200 * Gb, ct);
        }

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.DoesNotContain("full in about", fired.DetailText);
        Assert.Contains("The store volume has 200 GB free. The days until it is full are left out while a day mean is still taking in a change.", fired.DetailText);
        Assert.Contains("Still taking in a change: query_stats.", fired.DetailText);
    }

    [Fact]
    public async Task ASteadyRunaway_KeepsItsDaysUntilFull()
    {
        /* A store on 2 GB a day that has grown 20 GB a day for two days: the day before grew too, and its newest hours sit a day's growth
           over the same hours a day before, so the last day's growth is a daily rate and the text is the one a settled rate has always had. */
        var sizes = new long?[Days];
        sizes[Days - 1] = 400 * Gb;
        for (var day = Days - 2; day >= 0; day--)
        {
            sizes[day] = sizes[day + 1] + (day <= 1 ? 20 * Gb : 2 * Gb);
        }

        var ct = TestContext.Current.CancellationToken;
        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(new StoreGrowthReading(new List<StoreGrowthSeries> { new("store", true, sizes, 20 * Gb) }), 100 * Gb, ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.Equal(
            "The store's mean size over the last 24 hours is 20 GB above its mean over the 24 hours before. "
            + "Its typical day over the 14 days before is 2 GB. "
            + "The store volume has 100 GB free. At that rate it is full in about 5 days. "
            + "Find what is writing more than before. Shorten retention (config_collector_schedules), enable TimescaleDB compression, or move the store to a larger disk.",
            fired.DetailText);
    }

    [Fact]
    public async Task AStandingAlertWhoseGrowthReallyWorsens_StillPagesAgain()
    {
        /* A table on 1.2 GB a day starts to run away at 6 GB a day, and two days later at 15 GB a day. The first climb pages once, and the
           second, past 1.25 times the highest growth of the day after the first page, pages again. */
        static double Table(int hour) => 100.0 * Gb + 1.2 * Gb * hour / 24.0
            + (hour < 0 ? 0 : hour < 48 ? 6.0 * Gb * hour / 24.0 : 12.0 * Gb + 15.0 * Gb * (hour - 48) / 24.0);
        static double Store(int hour) => 400.0 * Gb + 2.0 * Gb * hour / 24.0 + Table(hour);
        var ct = TestContext.Current.CancellationToken;
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        var start = h.Now;
        var firedAt = new List<int>();

        for (var hour = 0; hour < 96; hour++)
        {
            h.Now = start.AddHours(hour);
            var before = h.Deliverer.Outcomes.Count;
            await e.ApplyStoreGrowthAsync(ReadingAt(hour, Table, Store), null, ct);
            if (h.Deliverer.Outcomes.Count > before)
            {
                firedAt.Add(hour);
            }
        }

        Assert.Equal(2, firedAt.Count);
        Assert.True(firedAt[0] < 24, $"first page at hour {firedAt[0]}");
        Assert.True(firedAt[1] > 48, $"second page at hour {firedAt[1]}");
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public void ARunawayThatStartsBelowAnOlderHighAfterAPurge_Fires()
    {
        /* 100 GB until a purge to 50 GB seven days before the runaway, flat, then 6 GB a day. Below the old high for days, so the new-high
           test alone stays quiet: the second day of growth fires it. */
        static double Purged(int hour) => hour < -7 * 24 ? 100.0 * Gb : hour < 0 ? 50.0 * Gb : 50.0 * Gb + 6.0 * Gb * hour / 24.0;

        var dayTwo = StoreGrowthJudge.Judge(SeriesAt("query_stats", false, 47, Purged), floorGb: 2);

        Assert.NotNull(dayTwo);
        Assert.True(dayTwo.Crossed);
        Assert.InRange(dayTwo.GrowthBytes, (long)(5.9 * Gb), (long)(6.1 * Gb));
    }

    [Fact]
    public async Task AStoreLineWithNoTypicalDay_IsNotARecovery()
    {
        /* A breach fires. An hour later the store line, still growing, has six daily changes (older days lost samples), so there is no typical
           day. The rate is unknown, not usual: no resolution. */
        var full = new long?[Days];
        full[Days - 1] = 400 * Gb;
        for (var day = Days - 2; day >= 0; day--)
        {
            full[day] = full[day + 1] + (day == 0 ? 20 * Gb : 2 * Gb);
        }

        var thin = (long?[])full.Clone();
        for (var day = 8; day < Days; day++)
        {
            thin[day] = null;
        }

        var ct = TestContext.Current.CancellationToken;
        var h = new DarlingSelfAlertTests.Harness();
        var e = h.Build();
        await e.ApplyStoreGrowthAsync(new StoreGrowthReading(new List<StoreGrowthSeries> { new("store", true, full) }), null, ct);
        Assert.Single(h.Deliverer.Outcomes);
        Assert.Null(StoreGrowthJudge.Baseline(thin));

        h.Now = h.Now.AddHours(1);
        await e.ApplyStoreGrowthAsync(new StoreGrowthReading(new List<StoreGrowthSeries> { new("store", true, thin) }), null, ct);

        Assert.Empty(h.History.Records);
        Assert.Single(h.Deliverer.Outcomes);
    }

    [Fact]
    public void ATypicalDayUnderAWholeTenthOfAGb_DoesNotPrintTypicalZero()
    {
        var line = new StoreGrowthLine("query_stats", false, 3 * Gb, (long)(0.03 * Gb), true);
        var verdict = new StoreGrowthVerdict(null, new List<StoreGrowthLine> { line });

        var shortMessage = DarlingSelfAlertEvaluator.BuildStoreGrowthShortMessage(verdict);
        var detail = DarlingSelfAlertEvaluator.BuildStoreGrowthDetail(verdict, null);

        Assert.DoesNotContain("typical 0 GB", shortMessage);
        Assert.Contains("query_stats grew 3 GB against a typical under 0.1 GB", shortMessage);
        Assert.DoesNotContain("typical 0 GB", detail);
        Assert.Equal("0 GB", StoreGrowthReader.FormatGb(0));
    }

    private static long?[] DaySizesAt(int hoursAfter, Func<int, double> bytesAtHour, Func<int, bool> missing) =>
        DaySizes(h => missing(hoursAfter - h) ? null : bytesAtHour(hoursAfter - h));

    /// <summary>Applies one reading an hour from hour 0 to <paramref name="hours"/> - 1 and returns the hour of each page.</summary>
    private static async Task<List<int>> ApplyHourlyAsync(DarlingSelfAlertTests.Harness h, DarlingSelfAlertEvaluator e, int hours, Func<int, StoreGrowthReading> readingAt, long? freeBytes = null)
    {
        var ct = TestContext.Current.CancellationToken;
        var start = h.Now;
        var firedAt = new List<int>();
        for (var hour = 0; hour < hours; hour++)
        {
            h.Now = start.AddHours(hour);
            var before = h.Deliverer.Outcomes.Count;
            await e.ApplyStoreGrowthAsync(readingAt(hour), freeBytes, ct);
            if (h.Deliverer.Outcomes.Count > before)
            {
                firedAt.Add(hour);
            }
        }

        return firedAt;
    }

    [Fact]
    public async Task ABelowHighRunaway_WhoseDayBeforeHasElevenSamples_KeepsItsAlert()
    {
        /* #10871: 100 GB until a purge to 50 GB seven days before, flat, then 6 GB a day, so it pages on its second day. At hour 60 the 24
           hours from 48 to 72 hours back hold 11 samples, so the day before has no growth value. Below its old high the table crosses only
           on the day before, so that reading is an unknown rate: no resolution, and the next full reading is the same alert, not a new one. */
        static double Purged(int hour) => hour < -7 * 24 ? 100.0 * Gb : hour < 0 ? 50.0 * Gb : 50.0 * Gb + 6.0 * Gb * hour / 24.0;
        static double Store(int hour) => 2000.0 * Gb + 10.0 * Gb * hour / 24.0 + Purged(hour);
        static bool Gap(int hour) => hour is >= -11 and <= 1;
        StoreGrowthReading Reading(int hour) => hour == 60
            ? new(new List<StoreGrowthSeries> { new("store", true, DaySizesAt(hour, Store, Gap), LastDayRiseAt(hour, Store, Gap)), new("query_stats", false, DaySizesAt(hour, Purged, Gap), LastDayRiseAt(hour, Purged, Gap)) })
            : ReadingAt(hour, Purged, Store);

        var thin = DaySizesAt(60, Purged, Gap);
        Assert.Null(thin[2]);
        Assert.Null(StoreGrowthJudge.DayGrowth(thin, 1));

        var h = new DarlingSelfAlertTests.Harness();
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 62, Reading);

        var first = Assert.Single(firedAt);
        Assert.InRange(first, 24, 47);
        Assert.Empty(h.History.Records);
    }

    /// <summary>query_stats on 1.2 GB a day takes a 20 GB step at hour 0, and query_plans on 1.2 GB a day a 200 GB step at hour 4.</summary>
    private static StoreGrowthReading TwoStepsAt(int hour)
    {
        static double First(int h) => 100.0 * Gb + 1.2 * Gb * h / 24.0 + (h >= 0 ? 20.0 * Gb : 0);
        static double Second(int h) => 80.0 * Gb + 1.2 * Gb * h / 24.0 + (h >= 4 ? 200.0 * Gb : 0);
        static double Store(int h) => 400.0 * Gb + 2.0 * Gb * h / 24.0 + First(h) + Second(h);
        return new(new List<StoreGrowthSeries>
        {
            SeriesAt("store", true, hour, Store),
            SeriesAt("query_stats", false, hour, First),
            SeriesAt("query_plans", false, hour, Second),
        });
    }

    [Fact]
    public async Task ASecondObjectThatCrossesInsideTheSettleWindow_PagesAndNamesIt()
    {
        /* #10871: query_stats pages at hour 2. At hour 4 query_plans crosses with a larger growth. It is not the event the first page
           reported, so it pages, and the page names it. */
        var h = new DarlingSelfAlertTests.Harness();
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 5, TwoStepsAt);

        Assert.Equal(new[] { 2, 4 }, firedAt);
        Assert.DoesNotContain("query_plans", h.Deliverer.Outcomes[0].DetailText);
        Assert.Contains("query_plans grew", h.Deliverer.Outcomes[1].DetailText);
        Assert.Contains("Largest object: query_plans grew", h.Deliverer.Outcomes[1].ShortMessage);
    }

    [Fact]
    public async Task AnObjectsSteadyGrowthInsideItsSettleWindow_DoesNotPageAgain()
    {
        /* #10871: after the pages at hours 2 and 4, query_stats' growth keeps climbing as its day mean takes in the step, to more than 1.25
           times what either page reported, and query_plans' does too. Inside their windows that only raises their marks: no third page. */
        var h = new DarlingSelfAlertTests.Harness();
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 48, TwoStepsAt);

        var atFirstPage = StoreGrowthJudge.DayGrowth(TwoStepsAt(2).Series[1].Sizes, 0)!.Value;
        var atHourTwenty = StoreGrowthJudge.DayGrowth(TwoStepsAt(20).Series[1].Sizes, 0)!.Value;
        Assert.True(atHourTwenty > 1.25 * atFirstPage, $"{atHourTwenty} against {atFirstPage}");
        Assert.Equal(new[] { 2, 4 }, firedAt);
        Assert.Empty(h.History.Records);
    }

    /// <summary>table_1 to table_6 on 1.2 GB a day take steps of 21 to 26 GB at hour 0, and table_7 on 1.2 GB a day a 10 GB step at hour 4,
    /// then a 400 GB step at <paramref name="bigStepAt"/>.</summary>
    private static StoreGrowthReading SevenStepsAt(int hour, int bigStepAt)
    {
        static double Table(int h, double stepGb) => 100.0 * Gb + 1.2 * Gb * h / 24.0 + (h >= 0 ? stepGb * Gb : 0);
        double Seventh(int h) => 100.0 * Gb + 1.2 * Gb * h / 24.0 + (h >= 4 ? 10.0 * Gb : 0) + (h >= bigStepAt ? 400.0 * Gb : 0);
        var series = new List<StoreGrowthSeries>();
        double Store(int h)
        {
            var total = 400.0 * Gb + 2.0 * Gb * h / 24.0 + Seventh(h);
            for (var i = 1; i <= 6; i++)
            {
                total += Table(h, 20 + i);
            }

            return total;
        }

        series.Add(new("store", true, DaySizesAt(hour, Store)));
        for (var i = 1; i <= 6; i++)
        {
            var step = 20.0 + i;
            series.Add(new($"table_{i}", false, DaySizesAt(hour, h => Table(h, step))));
        }

        series.Add(new("table_7", false, DaySizesAt(hour, Seventh)));
        return new(series);
    }

    [Fact]
    public async Task AnObjectPastTheListedFive_ThatCrossesAfterAPage_DoesNotPage()
    {
        /* #10871: six objects cross and page at hour 2, and the text lists the five largest. table_7 crosses at hour 9 with less growth than
           all six. The text would list the same five objects as the first page, so a page from it would show no cause: no second page. */
        var h = new DarlingSelfAlertTests.Harness();
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 20, hour => SevenStepsAt(hour, bigStepAt: 1000));

        var atNine = StoreGrowthJudge.Judge(SevenStepsAt(9, 1000), h.StoreGrowth);
        Assert.Equal(7, atNine.Objects.Count);
        Assert.Equal("table_7", atNine.Objects[6].Name);
        Assert.Equal(new[] { 2 }, firedAt);
        Assert.DoesNotContain("table_7", Assert.Single(h.Deliverer.Outcomes).DetailText);
    }

    [Fact]
    public async Task AnObjectPastTheListedFive_PagesAndIsNamed_OnceItGrowsIntoTheFive()
    {
        /* #10871: the same seven objects, and table_7 takes a 400 GB step at hour 12, so its growth ranks first. It is listed and carries no
           mark (no page named it), so it pages at hour 12, after the cooldown, and the page names it. */
        var h = new DarlingSelfAlertTests.Harness();
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 20, hour => SevenStepsAt(hour, bigStepAt: 12));

        Assert.Equal(new[] { 2, 12 }, firedAt);
        Assert.DoesNotContain("table_7", h.Deliverer.Outcomes[0].DetailText);
        Assert.Contains("table_7 grew", h.Deliverer.Outcomes[1].DetailText);
        Assert.Contains("Largest object: table_7 grew", h.Deliverer.Outcomes[1].ShortMessage);
    }

    [Fact]
    public async Task ACrossedLineWithNoGrowthForTheDayBefore_GivesNoDaysUntilFull()
    {
        /* #10871: a store on 2 GB a day takes a 20 GB day to a new high, and the day 48 to 72 hours back has too few samples, so the day
           before has no growth value. Nothing says the 20 GB is a daily rate rather than part of a step: no days until full. */
        var sizes = new long?[Days];
        sizes[Days - 1] = 400 * Gb;
        for (var day = Days - 2; day >= 0; day--)
        {
            sizes[day] = sizes[day + 1] + (day == 0 ? 20 * Gb : 2 * Gb);
        }

        sizes[2] = null;
        var ct = TestContext.Current.CancellationToken;
        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(new StoreGrowthReading(new List<StoreGrowthSeries> { new("store", true, sizes) }), 100 * Gb, ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.DoesNotContain("full in about", fired.DetailText);
        Assert.Contains("The store volume has 100 GB free. The days until it is full are left out", fired.DetailText);
    }

    [Fact]
    public async Task AnUnrelatedGrowthDayBeforeAStep_GivesNoDaysUntilFull()
    {
        /* #10871: a store on 1 GB a day grows 3 GB one day (3 times its typical day and over half the 5 GB floor), then 20 GB. The 3 GB day
           is not half of the 20 GB, so the 20 GB is not shown to be a daily rate: no days until full. */
        var sizes = new long?[Days];
        sizes[Days - 1] = 400 * Gb;
        for (var day = Days - 2; day >= 0; day--)
        {
            sizes[day] = sizes[day + 1] + (day == 0 ? 20 * Gb : day == 1 ? 3 * Gb : 1 * Gb);
        }

        var ct = TestContext.Current.CancellationToken;
        var h = new DarlingSelfAlertTests.Harness();
        await h.Build().ApplyStoreGrowthAsync(new StoreGrowthReading(new List<StoreGrowthSeries> { new("store", true, sizes) }), 100 * Gb, ct);

        var fired = Assert.Single(h.Deliverer.Outcomes);
        Assert.DoesNotContain("full in about", fired.DetailText);
        Assert.Contains("Still taking in a change: the store.", fired.DetailText);
    }

    [Fact]
    public void AnUnlistedObjectTakingIn_IsNotNamed_AndKeepsTheDaysUntilFull()
    {
        /* #10871: seven objects crossed and the text lists the five largest. Only the sixth is taking in a change, so the text names no
           object as taking in and the store's settled rate keeps its days until full. */
        var store = new StoreGrowthLine("store", true, 20 * Gb, 2 * Gb, true);
        var objects = new List<StoreGrowthLine>();
        for (var i = 1; i <= 7; i++)
        {
            objects.Add(new StoreGrowthLine($"table_{i}", false, (10 - i) * Gb, Gb / 2, true, TakingIn: i == 6));
        }

        var detail = DarlingSelfAlertEvaluator.BuildStoreGrowthDetail(new StoreGrowthVerdict(store, objects), 100 * Gb);

        Assert.DoesNotContain("table_6", detail);
        Assert.DoesNotContain("Still taking in", detail);
        Assert.Contains("At that rate it is full in about 5 days.", detail);
    }

    [Fact]
    public void AStoreWithNoTypicalDayYet_SaysSo_RatherThanATypicalZero()
    {
        /* One object crossed while the store line, judged but not crossed, has under 7 daily changes and shrank on the last day. */
        var store = new StoreGrowthLine("store", true, 0, null, false);
        var line = new StoreGrowthLine("query_stats", false, 3 * Gb, Gb / 2, true);

        var detail = DarlingSelfAlertEvaluator.BuildStoreGrowthDetail(new StoreGrowthVerdict(store, new List<StoreGrowthLine> { line }), 100 * Gb);

        Assert.Contains("It has no typical day yet", detail);
        Assert.Contains("is no higher than over the 24 hours before", detail);
        Assert.DoesNotContain("0 GB", detail);
        Assert.DoesNotContain("full in about", detail);
    }

    /// <summary>A store 100 GB below a high it held until 10 days before hour 0, on 0.5 GB a day.</summary>
    private static double BelowHighStore(int hour) => (hour < -10 * 24 ? 300.0 : 200.0) * Gb + 0.5 * Gb * hour / 24.0;

    /// <summary>A reading of the store line alone at <paramref name="hour"/>.</summary>
    private static StoreGrowthReading StoreOnlyAt(int hour, Func<int, double> storeBytes) =>
        new(new List<StoreGrowthSeries> { SeriesAt("store", true, hour, storeBytes) });

    [Fact]
    public async Task AOneOffStepBelowAnOlderHigh_ThatStraddlesADayBoundary_DoesNotPage()
    {
        /* #10881: the store, with a 16 GB floor, takes one 24 GB step at hour 0 and stays flat. At hour 31 the day before holds 8 hours of
           the step and the last day the rest, so the day means grow two days running: 8.5 GB (over half the floor) and then 16.5 GB (over
           the floor). The store has not grown since hour 0, so no hour to 72 pages, and no page gives a days-until-full figure. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 24.0 * Gb : 0);
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 16, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 73, hour => StoreOnlyAt(hour, Store), 500 * Gb);

        Assert.DoesNotContain(h.Deliverer.Outcomes, o => o.DetailText?.Contains("full in about", StringComparison.Ordinal) == true);
        Assert.Empty(firedAt);
    }

    [Fact]
    public async Task ASteadyClimbBelowAnOlderHigh_StillPagesOnItsSecondDay()
    {
        /* #10881: the same store climbs 20 GB a day from hour 0. Late in its second day the day before passes half the floor, and the
           last day is still climbing, so that day pages once. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 20.0 * Gb * hour / 24.0 : 0);
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 16, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 48, hour => StoreOnlyAt(hour, Store), 500 * Gb);

        var first = Assert.Single(firedAt);
        Assert.InRange(first, 24, 47);
    }

    [Fact]
    public void AFlatLastDayBelowAnOlderHigh_WithNoGrowthForTheDayBefore_IsNotHeld()
    {
        /* #10881: the straddling step at hour 31, with the day 48 to 72 hours back thinned to no value. The last day is flat, so the line
           would not cross whatever the day before did, and an unknown day before does not hold a standing alert open. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 24.0 * Gb : 0);
        var series = SeriesAt("store", true, 31, Store);
        series.Sizes[2] = null;

        var line = StoreGrowthJudge.Judge(series, floorGb: 16);

        Assert.NotNull(line);
        Assert.True(line.GrowthBytes >= 16 * Gb, $"the last day grew {line.GrowthBytes} bytes");
        Assert.False(line.Crossed);
        Assert.False(line.Held);
    }

    [Fact]
    public void ABelowHighClimbWithNoRiseForItsLastDay_IsHeld()
    {
        /* #10881, #10897: a table purged below an older high climbs 6 GB a day, judged at hour 60 with its last day's rise and without it
           (too few samples at the end of a day). With it, the line crosses and its growth is a daily rate. Without it, nothing shows the
           last day still climbs, so with no open alert the line is held: it neither starts an alert nor ends one. */
        static double Purged(int hour) => hour < -7 * 24 ? 100.0 * Gb : hour < 0 ? 50.0 * Gb : 50.0 * Gb + 6.0 * Gb * hour / 24.0;

        var known = StoreGrowthJudge.Judge(SeriesAt("query_stats", false, 60, Purged), floorGb: 2);
        var unknown = StoreGrowthJudge.Judge(new StoreGrowthSeries("query_stats", false, DaySizesAt(60, Purged)), floorGb: 2);

        Assert.NotNull(known);
        Assert.True(known.Crossed);
        Assert.False(known.TakingIn);
        Assert.NotNull(unknown);
        Assert.False(unknown.Crossed);
        Assert.True(unknown.Held);
    }

    [Fact]
    public void ARiseOverTooFewSamples_IsUnknown_SoABelowHighClimbIsHeld()
    {
        /* #10881, #10897: a mean of one sample is not a span's level. One sample in either span gives no rise, two do. The 6 GB a day climb
           at hour 60 with the day before's end left one sample (hours 33 to 35 missing): no rise, so with no open alert it is held. */
        Assert.Null(StoreGrowthJudge.LastDayRise(10.0 * Gb, 1, 10.0 * Gb, 4));
        Assert.Null(StoreGrowthJudge.LastDayRise(10.0 * Gb, 4, 10.0 * Gb, 1));
        Assert.Equal((long?)0, StoreGrowthJudge.LastDayRise(10.0 * Gb, 2, 10.0 * Gb, 2));

        static double Purged(int hour) => hour < -7 * 24 ? 100.0 * Gb : hour < 0 ? 50.0 * Gb : 50.0 * Gb + 6.0 * Gb * hour / 24.0;
        static bool Gap(int hour) => hour is >= 33 and <= 35;
        var rise = LastDayRiseAt(60, Purged, Gap);
        var line = StoreGrowthJudge.Judge(new StoreGrowthSeries("query_stats", false, DaySizesAt(60, Purged, Gap), rise), floorGb: 2);

        Assert.Null(rise);
        Assert.NotNull(line);
        Assert.False(line.Crossed);
        Assert.True(line.Held);
    }

    [Fact]
    public async Task AStraddlingStepWithItsNewestThreeHoursMissing_DoesNotPage()
    {
        /* #10897: the 24 GB straddling step, with a 16 GB floor, judged hourly with the samples of hours 29 to 31 missing. At hour 31 the
           newest 4 hours hold one sample, so the rise is unknown. The day means still grow two days running, but an unknown rise starts no
           alert, so no hour to 72 pages. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 24.0 * Gb : 0);
        static bool Gap(int hour) => hour is >= 29 and <= 31;
        StoreGrowthReading Reading(int hour) =>
            new(new List<StoreGrowthSeries> { new("store", true, DaySizesAt(hour, Store, Gap), LastDayRiseAt(hour, Store, Gap)) });
        Assert.Null(LastDayRiseAt(31, Store, Gap));
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 16, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 73, Reading, 500 * Gb);

        Assert.True(firedAt.Count == 0, $"paged at hours {string.Join(", ", firedAt)}");
    }

    [Fact]
    public void ASettledObjectThatPagesWhileTheStoreIsHeldAtAnUnknownRise_GivesNoDaysUntilFull()
    {
        /* #10897: at hour 31, with hours 29 to 31 missing, the store's straddling step grows two days running over its line with an unknown
           rise, so it is held. A table at a new high on its third day of 6 GB a day pages with a settled rate. The store's growth is not
           shown to be a daily rate, so the days until full are left out. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 24.0 * Gb : 0);
        static double Table(int hour) => 100.0 * Gb + (hour >= -48 ? 6.0 * Gb * (hour + 48) / 24.0 : 0);
        static bool Gap(int hour) => hour is >= 29 and <= 31;
        var verdict = StoreGrowthJudge.Judge(
            new StoreGrowthReading(new List<StoreGrowthSeries>
            {
                new("store", true, DaySizesAt(31, Store, Gap), LastDayRiseAt(31, Store, Gap)),
                new("query_stats", false, DaySizesAt(31, Table, Gap), LastDayRiseAt(31, Table, Gap)),
            }),
            new StoreGrowthSettings(true, 5, 2));

        var store = verdict.Store;
        Assert.NotNull(store);
        Assert.False(store.Crossed);
        Assert.True(store.Held);
        var table = Assert.Single(verdict.Objects);
        Assert.False(table.TakingIn);
        var detail = DarlingSelfAlertEvaluator.BuildStoreGrowthDetail(verdict, 500 * Gb);
        Assert.DoesNotContain("full in about", detail);
        Assert.Contains("The days until it is full are left out", detail);
    }

    [Fact]
    public async Task AStraddlingStepOnAStoreThatDropsOnceADay_DoesNotPage_AtAnyPhaseOfTheDrop()
    {
        /* #10881: the store below its older high, with a 5 GB floor, climbs 12 GB through each day and drops it once a day, and takes one
           24 GB step at hour 0. Two half-day means of the last day would read the tooth as a rise at some phases. The same hours a day apart
           sit at the same point of the tooth, so at no phase of the drop does any hour to 96 page. */
        for (var phase = 0; phase < 24; phase++)
        {
            var p = phase;
            double Store(int hour) => BelowHighStore(hour) + DailyTooth(hour, p, 12) + (hour >= 0 ? 24.0 * Gb : 0);
            var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 5, 2) };
            var firedAt = await ApplyHourlyAsync(h, h.Build(), 97, hour => StoreOnlyAt(hour, Store), 500 * Gb);

            Assert.True(firedAt.Count == 0, $"phase {p} paged at hours {string.Join(", ", firedAt)}");
        }
    }

    [Fact]
    public void AClimbOnAStoreThatDropsOnceADay_AndARunawayThatGrowsInOneBurstADay_StayCrossedOnceTheyCross()
    {
        /* #10881: below the older high, with a 5 GB floor, a store that climbs 6 GB a day net under a 6 GB daily tooth, and a store that
           grows 20 GB a day in one 2-hour burst. At every phase of the drop or the burst each crosses by its third day and stays crossed
           every hour after, to hour 96, so an open alert neither resolves nor pages again each day. */
        for (var phase = 0; phase < 24; phase++)
        {
            var p = phase;
            double Climb(int hour) => BelowHighStore(hour) + DailyTooth(hour, p, 6) + (hour >= 0 ? 6.0 * Gb * hour / 24.0 : 0);
            double Burst(int hour) => BelowHighStore(hour) + (hour < p ? 0 : 20.0 * Gb * ((hour - p) / 24 + Math.Min(1.0, (hour - p) % 24 / 2.0)));
            foreach (var (shape, bytes) in new (string, Func<int, double>)[] { ("climb", (Func<int, double>)Climb), ("burst", (Func<int, double>)Burst) })
            {
                var crossed = Enumerable.Range(0, 97).Select(hour => StoreGrowthJudge.Judge(SeriesAt("store", true, hour, bytes), floorGb: 5)?.Crossed == true).ToList();
                var first = crossed.IndexOf(true);
                Assert.True(first is >= 0 and < 72, $"{shape} at phase {p} first crossed at hour {first}");
                var dropped = Enumerable.Range(first, 97 - first).Where(hour => !crossed[hour]).ToList();
                Assert.True(dropped.Count == 0, $"{shape} at phase {p} crossed at {first} and not at hours {string.Join(", ", dropped)}");
            }
        }
    }

    [Fact]
    public void ASettledObjectThatPagesWhileTheStoresOwnStepIsRejected_GivesNoDaysUntilFull()
    {
        /* #10881: at hour 31 the store's straddling step grows two days running over its line but its last day is flat, so the store does
           not cross, and its growth is the rest of a change that has ended. A table at a new high on its third day of 6 GB a day pages with
           a settled rate. Free space over the store's growth would be a count of days off a step, so the figure is left out. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 24.0 * Gb : 0);
        static double Table(int hour) => 100.0 * Gb + (hour >= -48 ? 6.0 * Gb * (hour + 48) / 24.0 : 0);
        var verdict = StoreGrowthJudge.Judge(
            new StoreGrowthReading(new List<StoreGrowthSeries> { SeriesAt("store", true, 31, Store), SeriesAt("query_stats", false, 31, Table) }),
            new StoreGrowthSettings(true, 5, 2));

        var store = verdict.Store;
        Assert.NotNull(store);
        Assert.False(store.Crossed);
        Assert.True(store.Stepped);
        var table = Assert.Single(verdict.Objects);
        Assert.False(table.TakingIn);
        var detail = DarlingSelfAlertEvaluator.BuildStoreGrowthDetail(verdict, 500 * Gb);
        Assert.DoesNotContain("full in about", detail);
        Assert.Contains("The days until it is full are left out", detail);
    }

    /// <summary>A store 200 GB below a high it held until 5 days before hour 0, on 0.5 GB a day, so the high stays in the 14 days before
    /// every hour these tests read.</summary>
    private static double FarBelowHighStore(int hour) => (hour < -5 * 24 ? 400.0 : 200.0) * Gb + 0.5 * Gb * hour / 24.0;

    /// <summary>A store climbing 20 GB a day from hour 0 that slows to 8 GB a day at hour 48 and stops at hour 120.</summary>
    private static double SlowingClimbStore(int hour) =>
        FarBelowHighStore(hour) + (hour < 0 ? 0 : hour < 48 ? 20.0 * hour / 24.0 : hour < 120 ? 40.0 + 8.0 * (hour - 48) / 24.0 : 64.0) * Gb;

    /// <summary>The hours from 60 to 89 at which the slowing climb, with no open alert, fails the climb check.</summary>
    private static List<int> SlowedHours() =>
        Enumerable.Range(60, 30).Where(hour => StoreGrowthJudge.Judge(SeriesAt("store", true, hour, SlowingClimbStore), floorGb: 5) is { Crossed: false, Stepped: true }).ToList();

    [Fact]
    public async Task ABelowHighClimbThatSlows_PagesOnce_AndResolvesOnlyOnceItStopsGrowingTwoDaysRunning()
    {
        /* #10897: below its older high, with a 5 GB floor, the store climbs 20 GB a day from hour 0, slows to 8 GB a day at hour 48 and stops
           at hour 120. The day-mean growth still carries the old rate while the newest 4 hours show the new one, so for some hours a day
           after the slowdown the climb check fails. The line crossed on the alert still standing, so it stays crossed: one page, no
           resolution while it grows two days running, and one once that growth ends. */
        var slowed = SlowedHours();
        Assert.True(slowed.Count > 0, "no hour after the slowdown fails the climb check");

        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 5, 2) };
        var e = h.Build();
        var firedAt = await ApplyHourlyAsync(h, e, 120, hour => StoreOnlyAt(hour, SlowingClimbStore), 500 * Gb);

        Assert.True(firedAt.Count == 1, $"paged at hours {string.Join(", ", firedAt)}, failing the climb check at hours {string.Join(", ", slowed)}");
        Assert.InRange(firedAt[0], 24, 47);
        Assert.True(h.History.Records.Count == 0, $"{h.History.Records.Count} resolutions while the store still grew 8 GB a day");

        h.Now = h.Now.AddHours(1);
        var afterStop = await ApplyHourlyAsync(h, e, 48, hour => StoreOnlyAt(120 + hour, SlowingClimbStore), 500 * Gb);

        Assert.Empty(afterStop);
        var resolution = Assert.Single(h.History.Records);
        Assert.Equal("Store Growth Resolved", resolution.MetricName);
    }

    [Fact]
    public void AnOpenLineWhoseClimbCheckFails_StaysCrossedAsTakingIn_AndGivesNoDaysUntilFull()
    {
        /* #10897: the slowing climb at the first hour its climb check fails. With no open alert it is a change that has ended (stepped, not
           crossed). Open, it stays crossed, and its growth still carries the old rate, so it is taking in and the text gives no days until
           full. A known-flat last day with no growth for the day before is held while open, not resolved. */
        var hour = SlowedHours()[0];
        var settings = new StoreGrowthSettings(true, 5, 2);
        var open = new HashSet<string> { StoreGrowthJudge.LineKey(true, "store") };

        var kept = StoreGrowthJudge.Judge(StoreOnlyAt(hour, SlowingClimbStore), settings, open);

        Assert.NotNull(kept.Store);
        Assert.True(kept.Store.Crossed);
        Assert.True(kept.Store.TakingIn);
        Assert.False(kept.Store.Stepped);
        Assert.DoesNotContain("full in about", DarlingSelfAlertEvaluator.BuildStoreGrowthDetail(kept, 500 * Gb));

        static double Step(int h) => BelowHighStore(h) + (h >= 0 ? 24.0 * Gb : 0);
        var series = SeriesAt("store", true, 31, Step);
        series.Sizes[2] = null;
        Assert.False(StoreGrowthJudge.Judge(series, floorGb: 16)?.Held);
        Assert.True(StoreGrowthJudge.Judge(series, floorGb: 16, open: true)?.Held);

        /* An open line whose rise is unknown (too few samples at a span) stays crossed, taking in. */
        static double Purged(int h) => h < -7 * 24 ? 100.0 * Gb : h < 0 ? 50.0 * Gb : 50.0 * Gb + 6.0 * Gb * h / 24.0;
        var unknown = StoreGrowthJudge.Judge(new StoreGrowthSeries("query_stats", false, DaySizesAt(60, Purged)), floorGb: 2, open: true);
        Assert.NotNull(unknown);
        Assert.True(unknown.Crossed);
        Assert.True(unknown.TakingIn);
    }

    [Fact]
    public async Task ABelowHighClimbUnderALargerDailyDrop_WithOneSampleOutOfItsNewestSpan_DoesNotResolve_AtAnyPhaseOfTheDrop()
    {
        /* #10897: below its older high, with a 5 GB floor, the store climbs 6 GB a day net under a 12 GB tooth it drops once a day. Sweep
           stamps jitter, so a sample at a span's edge can fall out of it: on the hours the top of the tooth is the oldest sample of the
           newest 4 hours, that sample is left out of the span (it stays in its day). The rise then reads about 3.4 GB of the 6 GB growth,
           under the climb check's bar. The line crossed on the standing alert, so it stays crossed: one page and no resolution to hour 120. */
        for (var phase = 0; phase < 24; phase++)
        {
            var p = phase;
            double Store(int hour) => FarBelowHighStore(hour) + DailyTooth(hour, p, 12) + (hour >= 0 ? 6.0 * Gb * hour / 24.0 : 0);
            bool AtEdge(int hour) => ((hour - 3 - p) % 24 + 24) % 24 == 23;
            StoreGrowthReading Reading(int hour) => AtEdge(hour)
                ? new(new List<StoreGrowthSeries> { new("store", true, DaySizesAt(hour, Store), LastDayRiseAt(hour, Store, m => m == hour - 3)) })
                : StoreOnlyAt(hour, Store);
            var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 5, 2) };
            var firedAt = await ApplyHourlyAsync(h, h.Build(), 121, Reading, 500 * Gb);

            Assert.True(firedAt.Count == 1, $"phase {p} paged at hours {string.Join(", ", firedAt)}");
            Assert.True(h.History.Records.Count == 0, $"phase {p} resolved {h.History.Records.Count} times");
        }
    }

    /// <summary>A table at a new high on its third day of 6 GB a day at <paramref name="pageHour"/>, so it pages there with a settled rate.</summary>
    private static double SettledTable(int pageHour, int hour) =>
        100.0 * Gb + (hour >= pageHour - 48 ? 6.0 * Gb * (hour - pageHour + 48) / 24.0 : 0);

    /// <summary>Reads the store and <see cref="SettledTable"/> hourly from <paramref name="pageHour"/> to hour 72, with a 5 GB store floor and
    /// 500 GB free, and returns the hour and the text of each page.</summary>
    private static async Task<(List<int> Hours, List<string> Details)> PagesFromAsync(int pageHour, Func<int, double> storeBytes, Func<int, bool>? missing = null)
    {
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 5, 2) };
        double Table(int at) => SettledTable(pageHour, at);
        StoreGrowthReading Reading(int at) => missing is null
            ? ReadingAt(at, Table, storeBytes)
            : new(new List<StoreGrowthSeries>
            {
                new("store", true, DaySizesAt(at, storeBytes, missing), LastDayRiseAt(at, storeBytes, missing)),
                new("query_stats", false, DaySizesAt(at, Table, missing), LastDayRiseAt(at, Table, missing)),
            });
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 73 - pageHour, hour => Reading(pageHour + hour), 500 * Gb);
        return (firedAt.Select(hour => pageHour + hour).ToList(), h.Deliverer.Outcomes.Select(o => o.DetailText ?? "").ToList());
    }

    /// <summary>The figure each page from <paramref name="pageHours"/> gives, as "hour (full in about N days)", after checking each reads
    /// from its hour pages once, there.</summary>
    private static async Task<List<string>> FiguresAsync(IEnumerable<int> pageHours, Func<int, double> storeBytes, Func<int, bool>? missing = null)
    {
        var figureAt = new List<string>();
        foreach (var pageHour in pageHours)
        {
            var (firedAt, details) = await PagesFromAsync(pageHour, storeBytes, missing);
            Assert.True(firedAt.SequenceEqual(new[] { pageHour }), $"read from hour {pageHour}, paged at hours {string.Join(", ", firedAt)}");
            var at = details[0].IndexOf("full in about ", StringComparison.Ordinal);
            if (at >= 0)
            {
                figureAt.Add($"{pageHour} ({details[0][at..details[0].IndexOf(" days", at, StringComparison.Ordinal)]} days)");
            }
            else
            {
                Assert.Contains("The store volume has 500 GB free. The days until it is full are left out because the store's growth over its last day is not shown to be a steady daily rate.", details[0]);
            }
        }

        return figureAt;
    }

    [Fact]
    public async Task AFinishedStoreStepUnderTheFloor_GivesNoDaysUntilFullOnAnObjectsPage_UntilTheStoreIsBackToItsUsualRate()
    {
        /* #10900: the store, with a 5 GB floor, takes one 24 GB step at hour 0 below its older high and goes on at its usual 0.5 GB a day.
           From hour 43 the step's remainder in the last day's mean is under the floor, so the store's line is no longer stepped, while that
           growth is still mostly the step to hour 46. A table at a new high on its third day of 6 GB a day pages with a settled rate at each
           hour from 31 to 46, read hourly from there to hour 72. The store's last day is known not to climb, so no page gives a days-until-full
           figure. From hour 47 the store's day means hold only its usual rate, its last day climbs, and the figure is back. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 24.0 * Gb : 0);
        var figureAt = new List<string>();
        for (var pageHour = 31; pageHour <= 46; pageHour++)
        {
            var (firedAt, details) = await PagesFromAsync(pageHour, Store);
            Assert.True(firedAt.SequenceEqual(new[] { pageHour }), $"read from hour {pageHour}, paged at hours {string.Join(", ", firedAt)}");
            var at = details[0].IndexOf("full in about ", StringComparison.Ordinal);
            if (at >= 0)
            {
                figureAt.Add($"{pageHour} ({details[0][at..details[0].IndexOf(" days", at, StringComparison.Ordinal)]} days)");
            }
            else
            {
                Assert.Contains("The store volume has 500 GB free. The days until it is full are left out", details[0]);
            }
        }

        Assert.True(figureAt.Count == 0, $"days until full on the page at hours {string.Join(", ", figureAt)}");
        var (backAt, back) = await PagesFromAsync(47, Store);
        Assert.Equal(new[] { 47 }, backAt);
        Assert.Contains("The store volume has 500 GB free. At that rate it is full in about", back[0]);
    }

    [Fact]
    public async Task AStoreThatClimbsSteadily_KeepsItsDaysUntilFullOnAnObjectsPage()
    {
        /* #10900: the forecast still counts days off a store that climbs. Below its older high at 2.5 GB a day, and at a new high at 2 GB a
           day, each at its own typical day and under the 5 GB floor, the store's last day climbs. The table's settled page at hour 43, read
           hourly to hour 72, counts the 500 GB free over the store's growth. */
        static double BelowHigh(int hour) => BelowHighStore(hour) + 2.0 * Gb * hour / 24.0;
        static double NewHigh(int hour) => 400.0 * Gb + 2.0 * Gb * hour / 24.0;
        foreach (var (store, days) in new (Func<int, double>, string)[] { ((Func<int, double>)BelowHigh, "200"), ((Func<int, double>)NewHigh, "250") })
        {
            var (firedAt, details) = await PagesFromAsync(43, store);
            Assert.Equal(new[] { 43 }, firedAt);
            Assert.Contains($"The store volume has 500 GB free. At that rate it is full in about {days} days.", details[0]);
        }
    }

    [Fact]
    public async Task AFinishedStepThatSetTheStoresNewHigh_GivesNoDaysUntilFullOnAnObjectsPage()
    {
        /* #10915: the store, with a 5 GB floor and no older high, takes one 24 GB step at hour 0 that sets its new 14-day high, and goes on at
           0.5 GB a day. In hours 43 to 46 the step's remainder in the last day's mean is under the floor, so the store does not cross,
           while its growth is still mostly the step and its newest hours sit only 0.5 GB over the same hours a day before. The table's
           settled page at each of those hours gives no days-until-full figure, as below an older high. */
        static double Store(int hour) => 200.0 * Gb + 0.5 * Gb * hour / 24.0 + (hour >= 0 ? 24.0 * Gb : 0);
        for (var hour = 43; hour <= 46; hour++)
        {
            var series = SeriesAt("store", true, hour, Store);
            var line = StoreGrowthJudge.Judge(series, floorGb: 5);
            Assert.NotNull(line);
            Assert.False(line.Crossed);
            Assert.True(line.GrowthBytes < 5 * Gb, $"hour {hour}: the store grew {line.GrowthBytes} bytes");
            Assert.True(series.Sizes[0] > StoreGrowthJudge.PriorHigh(series.Sizes), $"hour {hour}: the store is not at a new high");
            Assert.True(series.LastDayRise < StoreGrowthJudge.ClimbRiseShare * line.GrowthBytes, $"hour {hour}: the store's last day climbs");
        }

        var figureAt = await FiguresAsync(Enumerable.Range(43, 4), Store);

        Assert.True(figureAt.Count == 0, $"days until full on the page at hours {string.Join(", ", figureAt)}");
    }

    [Fact]
    public async Task AFinishedStepWithAnUnknownRise_GivesNoDaysUntilFullOnAnObjectsPage()
    {
        /* #10915: the #10900 store (a 24 GB step at hour 0 below its older high, 0.5 GB a day, a 5 GB floor) with the sweeps at hours 40 to 42
           skipped. At hour 43 the newest 4 hours hold one sample, so the last day's rise is unknown, while the growth (under the floor) is
           still mostly the step. The table's settled page there gives no days-until-full figure. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 24.0 * Gb : 0);
        static bool Skipped(int hour) => hour is >= 40 and <= 42;
        Assert.Null(LastDayRiseAt(43, Store, Skipped));

        var figureAt = await FiguresAsync(new[] { 43 }, Store, Skipped);

        Assert.True(figureAt.Count == 0, $"days until full on the page at hours {string.Join(", ", figureAt)}");
    }

    [Fact]
    public async Task AStepUnderTheFloorInItsFirstDay_GivesNoDaysUntilFullOnAnObjectsPage_AlsoWhileTheNewestFourHoursStraddleIt()
    {
        /* #10915: below its older high, on 0.5 GB a day with a 5 GB floor, the store takes a 4.4 GB step at hour 0, so its growth never
           reaches the floor. Through the step's first day the newest 4 hours sit the whole step over the same hours a day before, so the
           climb check passes, while the day before is the usual 0.5 GB. At hours 0 to 2 those 4 hours straddle the step and read up to
           six times its share of the day's growth. The table's settled page at each hour from 0 to 23 gives no days-until-full figure
           from the part of the step taken in so far. */
        static double Store(int hour) => BelowHighStore(hour) + (hour >= 0 ? 4.4 * Gb : 0);
        for (var hour = 0; hour <= 23; hour++)
        {
            var series = SeriesAt("store", true, hour, Store);
            var line = StoreGrowthJudge.Judge(series, floorGb: 5);
            Assert.NotNull(line);
            Assert.False(line.Crossed);
            Assert.True(series.LastDayRise >= StoreGrowthJudge.ClimbRiseShare * line.GrowthBytes, $"hour {hour}: the store's climb check fails");
        }

        var figureAt = await FiguresAsync(Enumerable.Range(0, 24), Store);

        Assert.True(figureAt.Count == 0, $"days until full on the page at hours {string.Join(", ", figureAt)}");
    }

    [Fact]
    public async Task AStoreHeldLevelBelowAnOlderHigh_IsNotTakingInAChange_AndGivesNoFigureOnAnyOfSixHourlyPages()
    {
        /* #10915: below its older high, the store grows 0.5 GB an hour and retention cuts 3 GB every 7 hours, so it holds level. Its day
           means move by under 0.2 GB as the cuts fall across a day's edge, and its newest 4 hours jump about against the same hours a
           day before. The table's settled page at each hour from 39 to 44 gives no days-until-full figure and never names a change being
           taken in. */
        static double Store(int hour) => (hour < -10 * 24 ? 300.0 : 200.0) * Gb + (hour % 7 + 7) % 7 * 0.5 * Gb;
        var takingIn = new List<int>();
        var said = 0;
        var figureAt = new List<string>();
        for (var pageHour = 39; pageHour <= 44; pageHour++)
        {
            var (firedAt, details) = await PagesFromAsync(pageHour, Store);
            Assert.True(firedAt.SequenceEqual(new[] { pageHour }), $"read from hour {pageHour}, paged at hours {string.Join(", ", firedAt)}");
            if (details[0].Contains("taking in a change", StringComparison.Ordinal))
            {
                takingIn.Add(pageHour);
            }

            var at = details[0].IndexOf("full in about ", StringComparison.Ordinal);
            if (at >= 0)
            {
                figureAt.Add($"{pageHour} ({details[0][at..details[0].IndexOf(" days", at, StringComparison.Ordinal)]} days)");
            }

            if (details[0].Contains("The days until it is full are left out because the store's growth over its last day is not shown to be a steady daily rate.", StringComparison.Ordinal))
            {
                said++;
            }
        }

        Assert.True(takingIn.Count == 0, $"taking in a change on the page at hours {string.Join(", ", takingIn)}");
        Assert.True(figureAt.Count == 0, $"days until full on the page at hours {string.Join(", ", figureAt)}");
        Assert.True(said >= 4, $"{said} of 6 pages say the store's growth is not a steady daily rate");
    }

    /// <summary>An object on 0.2 GB a day that runs away at <paramref name="gbADay"/> GB a day from hour 0, at a new high every hour after.</summary>
    private static double RunawayObject(int hour, double gbADay) => 100.0 * Gb + 0.2 * Gb * hour / 24.0 + (hour >= 0 ? gbADay * Gb * hour / 24.0 : 0);

    /// <summary>query_plans on 1.2 GB a day takes a 10 GB step at hour 0 (a new high), is purged by 50 GB at hour 72, and takes a 30 GB step
    /// at hour 120 that stays below its high.</summary>
    private static double StepPurgeStep(int hour) => 100.0 * Gb + 1.2 * Gb * hour / 24.0
        + (hour >= 0 ? 10.0 * Gb : 0) - (hour >= 72 ? 50.0 * Gb : 0) + (hour >= 120 ? 30.0 * Gb : 0);

    private static StoreGrowthReading TwoObjectsAt(int hour)
    {
        static double Store(int h) => 400.0 * Gb + 2.0 * Gb * h / 24.0 + StepPurgeStep(h) + RunawayObject(h, 20);
        return new(new List<StoreGrowthSeries>
        {
            SeriesAt("store", true, hour, Store),
            SeriesAt("query_plans", false, hour, StepPurgeStep),
            SeriesAt("query_stats", false, hour, h => RunawayObject(h, 20)),
        });
    }

    [Fact]
    public async Task AnObjectThatStoppedCrossing_IsNotOpen_SoItsFinishedStepBelowItsHighDoesNotPage_WhileAnotherObjectKeepsTheAlertUp()
    {
        /* #10897: query_plans takes a 10 GB step to a new high and query_stats runs away at 20 GB a day, and both page. query_plans stops
           crossing within two days while query_stats keeps the alert standing to hour 167. query_plans is purged at hour 72 and takes a
           30 GB step at hour 120, below its older high, that straddles a day boundary: a finished step, which the climb check rejects. It
           stopped crossing, so it is no longer open, it does not cross, and no hour from 72 pages. */
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 1000, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 168, TwoObjectsAt);

        Assert.True(firedAt.Count > 0 && firedAt.All(hour => hour < 72), $"paged at hours {string.Join(", ", firedAt)}");
        Assert.Empty(h.History.Records);
        var step = SeriesAt("query_plans", false, 146, StepPurgeStep);
        Assert.False(StoreGrowthJudge.Judge(step, floorGb: 2)?.Crossed);
        Assert.True(StoreGrowthJudge.Judge(step, floorGb: 2, open: true)?.Crossed);
    }

    /// <summary>A store 300 GB below a high it held until 2 days before hour 0, on 0.5 GB a day, with query_stats' 3 GB a day runaway from
    /// hour 0 in it, a climb of 20 GB a day from hour 0 to hour 48 when <paramref name="climbFirst"/>, and <paramref name="after"/>.</summary>
    private static double StoreWithRunaway(int hour, bool climbFirst, Func<int, double> after) =>
        (hour < -48 ? 500.0 : 200.0) * Gb + 0.5 * Gb * hour / 24.0 + RunawayObject(hour, 3) - 100.0 * Gb
        + (climbFirst && hour >= 0 ? 20.0 * Gb * Math.Min(hour, 48) / 24.0 : 0) + after(hour);

    private static StoreGrowthReading StoreAndRunawayAt(int hour, bool climbFirst, Func<int, double> after) =>
        new(new List<StoreGrowthSeries>
        {
            SeriesAt("store", true, hour, h => StoreWithRunaway(h, climbFirst, after)),
            SeriesAt("query_stats", false, hour, h => RunawayObject(h, 3)),
        });

    /// <summary>A 48 GB step at hour 120.</summary>
    private static double StepAt120(int hour) => hour >= 120 ? 48.0 * Gb : 0;

    [Fact]
    public async Task AStoreLineThatStoppedCrossing_IsNotOpen_SoItsFinishedStepBelowItsHighDoesNotPage_WhileAnObjectKeepsTheAlertUp()
    {
        /* #10897: with a 16 GB store floor, query_stats runs away at 3 GB a day from hour 0 and keeps the alert standing to hour 167. The
           store, below its older high, also climbs 20 GB a day to hour 48, so its line crosses on its second day and stops crossing on
           its third. At hour 120 it takes a 48 GB step, still below its high, that straddles a day boundary: a finished step. The store
           line stopped crossing, so it is no longer open, it does not cross, and no hour from 72 pages. */
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 16, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 168, hour => StoreAndRunawayAt(hour, true, StepAt120), 500 * Gb);

        Assert.True(firedAt.Count > 0 && firedAt.All(hour => hour < 72), $"paged at hours {string.Join(", ", firedAt)}");
        Assert.Empty(h.History.Records);
        Assert.Contains(Enumerable.Range(24, 48), hour => StoreGrowthJudge.Judge(StoreAndRunawayAt(hour, true, StepAt120), h.StoreGrowth).Store?.Crossed == true);
        var step = StoreAndRunawayAt(146, true, StepAt120).Series[0];
        Assert.False(StoreGrowthJudge.Judge(step, floorGb: 16)?.Crossed);
        Assert.True(StoreGrowthJudge.Judge(step, floorGb: 16, open: true)?.Crossed);
    }

    [Fact]
    public async Task AnObjectPage_ThenAFinishedStepBelowAnOlderHigh_OnAStoreLineThatNeverCrossed_DoesNotPage()
    {
        /* #10897: the same runaway and store with no climb. Every page names the store line, which never crosses, so its mark is not open,
           and its 48 GB straddling step at hour 120 does not page. */
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 16, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 168, hour => StoreAndRunawayAt(hour, false, StepAt120), 500 * Gb);

        Assert.True(firedAt.Count > 0 && firedAt.All(hour => hour < 72), $"paged at hours {string.Join(", ", firedAt)}");
        Assert.Empty(h.History.Records);
        Assert.DoesNotContain(Enumerable.Range(0, 168), hour => StoreGrowthJudge.Judge(StoreAndRunawayAt(hour, false, StepAt120), h.StoreGrowth).Store?.Crossed == true);
    }

    [Fact]
    public async Task AStoreLineThatStoppedCrossing_AndThenClimbsAgainBelowItsHigh_PagesAgain()
    {
        /* #10897: the store line crosses on its first climb and stops crossing, while query_stats keeps the alert standing. From hour 120 it
           climbs 40 GB a day, still below its high: on that climb's second day it crosses again, with a growth over 1.25 times its mark,
           and pages once more. */
        static double Climb(int hour) => hour >= 120 ? 40.0 * Gb * (hour - 120) / 24.0 : 0;
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 16, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 180, hour => StoreAndRunawayAt(hour, true, Climb), 500 * Gb);

        Assert.True(firedAt.Count(hour => hour >= 72) == 1 && firedAt.Single(hour => hour >= 72) >= 144, $"paged at hours {string.Join(", ", firedAt)}");
        Assert.Empty(h.History.Records);
    }

    [Fact]
    public async Task AnOpenLineHeldForADayBeforeWithNoGrowthValue_StaysOpenAcrossTheHeldHours()
    {
        /* #10897: the slowing climb pages on its second day. At the first four hours its climb check fails, the day 48 to 72 hours back
           has no growth value, so the line is held: its rate is unknown. A held line keeps its state, so it is still open after those
           hours and stays crossed while its climb check still fails: one page, and no resolution to hour 119. */
        var slowed = SlowedHours();
        var held = slowed.Take(4).ToList();
        Assert.True(slowed.Count > 4 && slowed[4] == held[3] + 1, $"failing the climb check at hours {string.Join(", ", slowed)}");
        StoreGrowthReading Reading(int hour)
        {
            var reading = StoreOnlyAt(hour, SlowingClimbStore);
            if (held.Contains(hour))
            {
                reading.Series[0].Sizes[2] = null;
            }

            return reading;
        }

        Assert.All(held, hour => Assert.True(StoreGrowthJudge.Judge(Reading(hour).Series[0], floorGb: 5, open: true)?.Held));
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 5, 2) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 120, Reading, 500 * Gb);

        Assert.True(firedAt.Count == 1 && firedAt[0] is >= 24 and <= 47, $"paged at hours {string.Join(", ", firedAt)}");
        Assert.True(h.History.Records.Count == 0, $"{h.History.Records.Count} resolutions while the store still grew 8 GB a day");
    }

    [Fact]
    public async Task TwoObjectsOfDifferentKindsWithOneName_AreTwoLines_SoOneThatCrossesDoesNotOpenTheOther()
    {
        /* #10897: with a 16 GB object floor, the hypertable events runs away at 30 GB a day from hour 0 and keeps the alert standing to hour
           167. The table events, below an older high, takes a 60 GB step at hour 120 that straddles a day boundary: a finished step, which
           the climb check rejects. The table never crossed, so it is not open though the hypertable of the same name is: no hour from 72
           pages. */
        const string Hypertable = PerformanceMonitor.Darling.Storage.StoreSelfMetrics.HypertableObjectKind;
        static double Table(int x) => (x < -48 ? 300.0 : 100.0) * Gb + 0.2 * Gb * x / 24.0 + (x >= 120 ? 60.0 * Gb : 0);
        static double Runaway(int x) => RunawayObject(x, 30);
        static double Store(int x) => 400.0 * Gb + 0.5 * Gb * x / 24.0 + Runaway(x) + Table(x);
        StoreGrowthReading Reading(int hour) => new(new List<StoreGrowthSeries>
        {
            SeriesAt("store", true, hour, Store),
            SeriesAt("events", false, hour, Runaway) with { Kind = Hypertable },
            SeriesAt("events", false, hour, Table) with { Kind = "table" },
        });

        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = new StoreGrowthSettings(true, 1000, 16) };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 168, Reading);

        Assert.True(firedAt.Count > 0 && firedAt.All(hour => hour < 72), $"paged at hours {string.Join(", ", firedAt)}");
        Assert.NotEqual(StoreGrowthJudge.LineKey(false, "events", "table"), StoreGrowthJudge.LineKey(false, "events", Hypertable));
        var step = Reading(147).Series[2];
        Assert.False(StoreGrowthJudge.Judge(step, floorGb: 16)?.Crossed);
        Assert.True(StoreGrowthJudge.Judge(step, floorGb: 16, open: true)?.Crossed);
    }

    [Fact]
    public void TheThresholdText_ForAnOpenLineThatFailsTheClimbCheck_DoesNotSayItIsStillClimbing()
    {
        /* #10897: the slowing climb at the first hour its climb check fails, open, crosses only as an open line, so the text says two days
           running. At hour 40 it still climbs, and the text says so. */
        var settings = new StoreGrowthSettings(true, 5, 2);
        var open = new HashSet<string> { StoreGrowthJudge.LineKey(true, "store") };
        var kept = StoreGrowthJudge.Judge(StoreOnlyAt(SlowedHours()[0], SlowingClimbStore), settings, open);
        var climbing = StoreGrowthJudge.Judge(StoreOnlyAt(40, SlowingClimbStore), settings);

        Assert.True(kept.Store?.Kept);
        Assert.Equal("3 times its own baseline and at least 5 GB a day, at a new 14-day high, or two days running", DarlingSelfAlertEvaluator.BuildStoreGrowthThreshold(kept, 5));
        Assert.True(climbing.Store?.Crossed);
        Assert.False(climbing.Store?.Kept);
        Assert.Equal(
            "3 times its own baseline and at least 5 GB a day, at a new 14-day high, or two days running and still climbing",
            DarlingSelfAlertEvaluator.BuildStoreGrowthThreshold(climbing, 5));
    }

    /// <summary>query_plans below a high it held until 2 days before hour 0, on 0.2 GB a day: it climbs 20 GB a day from hour 0 to hour 48
    /// and takes an 80 GB step at hour 120 that stays below its high.</summary>
    private static double ClimbThenStep(int hour) => (hour < -48 ? 300.0 : 100.0) * Gb + 0.2 * Gb * hour / 24.0
        + (hour >= 0 ? 20.0 * Gb * Math.Min(hour, 48) / 24.0 : 0) + (hour >= 120 ? 80.0 * Gb : 0);

    /// <summary>The store line has no samples from hour 72 to hour 119 (stopped sweeps), so it cannot be judged from hour 84 to hour 154.</summary>
    private static bool StoreGap(int hour) => hour is >= 72 and < 120;

    private static StoreGrowthReading ClimbStepAndRunawayAt(int hour)
    {
        static double Store(int h) => 400.0 * Gb + 2.0 * Gb * h / 24.0 + ClimbThenStep(h) + RunawayObject(h, 20);
        return new(new List<StoreGrowthSeries>
        {
            new("store", true, DaySizesAt(hour, Store, StoreGap), LastDayRiseAt(hour, Store, StoreGap)),
            SeriesAt("query_plans", false, hour, ClimbThenStep),
            SeriesAt("query_stats", false, hour, h => RunawayObject(h, 20)),
        });
    }

    [Fact]
    public async Task AnObjectThatEndsOnAStoreLineGapDay_IsNotOpen_SoItsFinishedStepBelowItsHighDoesNotPage_WhileAnotherObjectKeepsTheAlertUp()
    {
        /* #10911: query_plans, below an older high, climbs 20 GB a day to hour 48 and crosses on its second day, while query_stats runs away
           at 20 GB a day and keeps the alert standing to hour 167. The store line has no samples from hour 72 to hour 119, so it cannot be
           judged from hour 84 to hour 154, and query_plans stops crossing in that stretch. At hour 120 it takes an 80 GB step, still below
           its high, that straddles a day boundary: a finished step. query_plans was judged ended on a missing store-line day, so it is no
           longer open, it does not cross once the store line is back, and no hour from 72 pages. */
        var settings = new StoreGrowthSettings(true, 1000, 2);
        var plans = StoreGrowthJudge.LineKey(false, "query_plans");
        var open = new HashSet<string> { plans };
        var h = new DarlingSelfAlertTests.Harness { StoreGrowth = settings };
        var firedAt = await ApplyHourlyAsync(h, h.Build(), 168, ClimbStepAndRunawayAt);

        Assert.True(firedAt.Count > 0 && firedAt.All(hour => hour < 72), $"paged at hours {string.Join(", ", firedAt)}");
        Assert.Empty(h.History.Records);
        Assert.Contains(Enumerable.Range(24, 48), hour => StoreGrowthJudge.Judge(ClimbStepAndRunawayAt(hour), settings).Objects.Any(o => o.Name == "query_plans"));
        bool EndedAt(int hour, bool storeJudged)
        {
            var verdict = StoreGrowthJudge.Judge(ClimbStepAndRunawayAt(hour), settings, open);
            return (verdict.Store is not null) == storeJudged && verdict.Ended?.Contains(plans) == true;
        }

        /* It ends only on hours the store line cannot be judged, so a reading that skips its end on those hours keeps it open. */
        Assert.Contains(Enumerable.Range(72, 83), hour => EndedAt(hour, storeJudged: false));
        Assert.DoesNotContain(Enumerable.Range(48, 107), hour => EndedAt(hour, storeJudged: true));
        var step = ClimbStepAndRunawayAt(155).Series[1];
        Assert.False(StoreGrowthJudge.Judge(step, floorGb: 2)?.Crossed);
        Assert.True(StoreGrowthJudge.Judge(step, floorGb: 2, open: true)?.Crossed);
    }
}
