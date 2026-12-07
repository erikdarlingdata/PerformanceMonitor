/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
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
}
