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

    /// <summary>
    /// #11443: a family stamps its first raw row when its read starts, so a family the time budget then stopped has a stamp and no
    /// facts. The clause and the structured block name only the families that ran: a left-out family is already named in the left-out list.
    /// </summary>
    [Fact]
    public void AFamilyLeftOutForTime_IsNotNamedAsCoveringHours()
    {
        var context = ContextWith(waitFirst: End.AddHours(-168), rawFirst: End.AddHours(-91));
        foreach (var family in new[] { RawDataClips.BadActorFamily, RawDataClips.ParameterSensitivityFamily, RawDataClips.PlanAdvisoryFamily })
        {
            context.RawFirstRows[family] = End.AddHours(-91);
        }

        context.FamiliesLeftOutForTime.Add(RawDataClips.ParameterSensitivityFamily);
        context.FamiliesLeftOutForTime.Add(RawDataClips.PlanAdvisoryFamily);

        var clip = Assert.Single(RawDataClips.For(context));
        Assert.Equal([RawDataClips.QueryStatsFamily, RawDataClips.BadActorFamily], clip.Families);
        var clause = RawDataClips.Describe([clip]);
        Assert.Contains("query_stats, bad_actor cover 91 h", clause, StringComparison.Ordinal);
        Assert.DoesNotContain(RawDataClips.ParameterSensitivityFamily, clause, StringComparison.Ordinal);
        Assert.DoesNotContain(RawDataClips.PlanAdvisoryFamily, clause, StringComparison.Ordinal);
    }

    [Fact]
    public void EveryRawFamilyLeftOutForTime_WritesNoClause()
    {
        var context = ContextWith(waitFirst: End.AddHours(-168), rawFirst: End.AddHours(-91));
        context.FamiliesLeftOutForTime.Add(RawDataClips.QueryStatsFamily);

        var clips = RawDataClips.For(context);

        Assert.Empty(clips);
        Assert.Null(RawDataClips.Describe(clips));
        Assert.Null(RawDataClips.ToPayload(clips));
    }
}
