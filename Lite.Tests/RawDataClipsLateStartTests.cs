/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #11406: a server whose collection began inside the window has its raw first row and the wait series' first sample at the same late
/// instant. The coverage caveat already reports the short window, so the raw retention clip must not name retention as the cause.
/// </summary>
public sealed class RawDataClipsLateStartTests
{
    private static readonly DateTime End = new(2026, 6, 8, 0, 0, 0, DateTimeKind.Unspecified);

    private static AnalysisContext ContextWith(DateTime waitFirst, DateTime rawFirst)
    {
        var context = new AnalysisContext
        {
            ServerId = 1,
            ServerName = "Synth",
            TimeRangeStart = End.AddHours(-168),
            TimeRangeEnd = End,
            Coverage = new WindowCoverage
            {
                NominalMs = 168 * 3_600_000.0,
                ObservedMs = (End - waitFirst).TotalMilliseconds,
                SampleCount = 10,
                FirstSampleTime = waitFirst,
                LastSampleTime = End
            }
        };
        context.RawFirstRows[RawDataClips.QueryStatsFamily] = rawFirst;
        return context;
    }

    [Fact]
    public void RawAndWaitSeriesStartingTogetherLate_IsNotARetentionClip()
    {
        var late = End.AddHours(-30);
        Assert.Empty(RawDataClips.For(ContextWith(waitFirst: late, rawFirst: late)));
        Assert.Empty(RawDataClips.For(ContextWith(waitFirst: late, rawFirst: late.AddMinutes(20))));
    }

    [Fact]
    public void RawStartingADayAfterTheWaitSeries_IsStillAClip()
    {
        var waitFirst = End.AddHours(-168);
        var clips = RawDataClips.For(ContextWith(waitFirst, rawFirst: waitFirst.AddDays(1)));
        var clip = Assert.Single(clips);
        Assert.Contains(RawDataClips.QueryStatsFamily, clip.Families);
        Assert.Equal(144, clip.HoursCovered, 1);
    }
}
