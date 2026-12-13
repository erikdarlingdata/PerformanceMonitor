// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// This file is part of the SQL Server Performance Monitor.
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #11545: a one-procedure trend point's <c>avg_cpu_ms</c> is matched by the bucket's instant, not by the text its time prints as.
/// #11541 changed the printed time to end in Z while the average's key kept the old text, and every point lost its average.
/// The two sides here name the same instants in different DateTime kinds, which printed differently before the Z, and the
/// match must hold whatever either side prints.
/// </summary>
public sealed class ProcedureAvgCpuByInstantTests
{
    private static readonly DateTime FirstBucket = new(2026, 9, 5, 10, 0, 0, DateTimeKind.Unspecified);
    private static readonly DateTime SecondBucket = FirstBucket.AddMinutes(5);
    private static readonly DateTime ThirdBucket = FirstBucket.AddMinutes(10);

    private static DarlingTrendReader.QueryDurationTrendPoint PointAt(DateTime bucket) =>
        new(bucket, 12.5, 4, 0.5) { PeakElapsedMsPerSecond = 20.0, FirstCollectionTime = bucket };

    private static List<DarlingTrendReader.QueryDurationTrendPoint> Points() =>
        [PointAt(FirstBucket), PointAt(SecondBucket), PointAt(ThirdBucket)];

    private static JsonElement[] Written(List<DarlingTrendReader.QueryDurationTrendPoint> points, bool withAvgCpu)
    {
        var disclosure = new DarlingMcpTrendTools.TrendDisclosure("raw", FirstBucket, ThirdBucket, false, "5 minutes", null);
        var reply = DarlingMcpTrendTools.SerializeTrend(
            "server", 1, points, disclosure, Array.Empty<BaselineDiscontinuity>(), DatabaseFilter.All, withAvgCpu: withAvgCpu);
        return JsonDocument.Parse(reply).RootElement.GetProperty("trend").EnumerateArray().Select(e => e.Clone()).ToArray();
    }

    [Fact]
    public void AvgCpu_IsMatchedByTheBucketInstant_WhateverKindEitherSideCarries()
    {
        /* The reader's keys are Utc here and the points' times are Unspecified (the store's own frame): the same instants, a different kind. */
        var averages = new Dictionary<DateTime, double>
        {
            [DateTime.SpecifyKind(FirstBucket, DateTimeKind.Utc)] = 1.2345,
            [DateTime.SpecifyKind(ThirdBucket, DateTimeKind.Utc)] = 7.0,
        };

        var trend = Written(DarlingMcpTrendTools.WithAvgCpu(Points(), averages), withAvgCpu: true);

        Assert.Equal(3, trend.Length);
        /* The printed time ends in Z, which no key was ever written with. */
        Assert.All(trend, p => Assert.EndsWith("Z", p.GetProperty("time").GetString(), StringComparison.Ordinal));
        Assert.Equal(1.23, trend[0].GetProperty("avg_cpu_ms").GetDouble());
        Assert.Equal(JsonValueKind.Null, trend[1].GetProperty("avg_cpu_ms").ValueKind);
        Assert.Equal(7.0, trend[2].GetProperty("avg_cpu_ms").GetDouble());
    }

    [Fact]
    public void AvgCpu_IsTheLastKeyOfAPoint_AndOnlyTheOneProcedureReplyCarriesIt()
    {
        var averages = new Dictionary<DateTime, double> { [FirstBucket] = 3.0 };

        var withAvg = Written(DarlingMcpTrendTools.WithAvgCpu(Points(), averages), withAvgCpu: true);
        var without = Written(Points(), withAvgCpu: false);

        Assert.Equal("avg_cpu_ms", withAvg[0].EnumerateObject().Last().Name);
        Assert.Equal(without[0].EnumerateObject().Select(p => p.Name), withAvg[0].EnumerateObject().Select(p => p.Name).SkipLast(1));
        Assert.All(without, p => Assert.False(p.TryGetProperty("avg_cpu_ms", out _)));
    }
}
