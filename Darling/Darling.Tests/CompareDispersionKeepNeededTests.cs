/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10454: <see cref="DarlingAnalysisService.KeepNeededDispersion"/>, which turns the baseline lookups an on-demand
/// comparison started beside its family stage into the buckets the banding reads and the metrics band_rules names as
/// left out. Pure: the lookups are built by hand, no store and no clock.
/// </summary>
public sealed class CompareDispersionKeepNeededTests
{
    private static readonly BaselineBucket CpuBucket = new() { Mean = 30, StdDev = 2, SampleCount = 900 };

    private static DarlingAnalysisService.DispersionLookup Read(string metric, BaselineBucket bucket) => new(metric, bucket, false, null);
    private static DarlingAnalysisService.DispersionLookup LeftOut(string metric) => new(metric, null, true, null);
    private static DarlingAnalysisService.DispersionLookup Failed(string metric) => new(metric, null, false, "the read failed");

    private static (IReadOnlyDictionary<string, BaselineBucket> Dispersion, IReadOnlyList<string> LeftOut) Keep(
        IReadOnlyList<DarlingAnalysisService.DispersionLookup> lookups, params string[] needed) =>
        DarlingAnalysisService.KeepNeededDispersion(lookups, needed, "cd10454-pure", logger: null);

    [Fact]
    public void ANeededLookupThatFailed_EmptiesTheBuckets_AndTheLeftOutList()
    {
        var (dispersion, leftOut) = Keep(
            [Read(MetricNames.Cpu, CpuBucket), LeftOut(MetricNames.IoLatency), Failed(MetricNames.IoWriteLatency)],
            MetricNames.Cpu, MetricNames.IoLatency, MetricNames.IoWriteLatency);

        Assert.Empty(dispersion);
        Assert.Empty(leftOut);
    }

    [Fact]
    public void AnUnneededLookupThatFailed_IsDropped_AndTheNeededBucketsStay()
    {
        var (dispersion, leftOut) = Keep(
            [Read(MetricNames.Cpu, CpuBucket), Failed(MetricNames.SessionCount)],
            MetricNames.Cpu);

        Assert.Same(CpuBucket, Assert.Single(dispersion, kv => kv.Key == MetricNames.Cpu).Value);
        Assert.Empty(leftOut);
    }

    [Fact]
    public void ANeededMetricNoLookupWasStartedFor_IsNamedLeftOut()
    {
        var (dispersion, leftOut) = Keep(
            [Read(MetricNames.Cpu, CpuBucket)],
            MetricNames.Cpu, MetricNames.IoLatency);

        Assert.Same(CpuBucket, Assert.Single(dispersion).Value);
        Assert.Equal(new[] { MetricNames.IoLatency }, leftOut);
    }

    [Fact]
    public void AnUnneededMetricThatWasLeftOut_IsDropped_AndTheNeededOnesAreNamedInOrdinalOrder()
    {
        var (dispersion, leftOut) = Keep(
            [Read(MetricNames.Cpu, CpuBucket), LeftOut(MetricNames.SessionCount), LeftOut(MetricNames.IoWriteLatency), LeftOut(MetricNames.IoLatency)],
            MetricNames.IoWriteLatency, MetricNames.Cpu, MetricNames.IoLatency);

        Assert.Same(CpuBucket, Assert.Single(dispersion).Value);
        Assert.Equal(new[] { MetricNames.IoLatency, MetricNames.IoWriteLatency }, leftOut);
    }
}
