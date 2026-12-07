/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10531: save_perfcast_projection's pure parts. One headroom row per limit from a PerfCastSummary, the decision a projection at 1x carries
/// in the shape the checks read, no decision on a what-if, and the tool's gating.
/// </summary>
public sealed class PerfCastSaveProjectionTests
{
    /// <summary>A Tuesday, 14:00 UTC.</summary>
    private static readonly DateTime Reached = new(2026, 12, 15, 14, 0, 0, DateTimeKind.Utc);

    private static readonly DateTime LookaheadEnd = new(2027, 1, 3, 20, 0, 0, DateTimeKind.Utc);

    private static PerfCastSummary Summary(PerfCastHeadroomState state, double? reachedAt, double highestOffered, DateTime? reachedOn, double? todayUse = 61.5) =>
        new(new PerfCastSubject("server", "box"), todayUse, new PerfCastLimit("cpu", 80.0, "percent of today's CPUs", "80% of today's 8 CPUs"),
            new PerfCastHeadroom(state, "queries", reachedAt, highestOffered, reachedOn, "sentence"), [], false, null);

    [Fact]
    public void AReachedAtTodaySummary_MapsToItsRow_WithTheDateAndNoNotReachedBound()
    {
        var row = DarlingMcpPerfCastSaveTools.HeadroomRowOf("cpu", Summary(PerfCastHeadroomState.ReachedAtToday, 1.0, 2.5, Reached));
        Assert.NotNull(row);
        Assert.Equal("cpu", row.LimitName);
        Assert.Equal("percent of today's CPUs", row.Unit);
        Assert.Equal(61.5, row.TodayUse);
        Assert.Equal(80.0, row.LimitValue);
        Assert.Equal(1.0, row.ReachedAtMultiplier);
        Assert.Null(row.NotReachedUpTo);
        Assert.Equal(Reached, row.ReachedOn);
        Assert.Equal(DateTimeKind.Utc, row.ReachedOn!.Value.Kind);
    }

    [Fact]
    public void AReachedWithGrowthSummary_MapsToItsRow_WithTheMultiplierAndNoNotReachedBound()
    {
        var row = DarlingMcpPerfCastSaveTools.HeadroomRowOf("cpu", Summary(PerfCastHeadroomState.ReachedWithGrowth, 1.4, 2.5, Reached.AddDays(3)));
        Assert.NotNull(row);
        Assert.Equal(1.4, row.ReachedAtMultiplier);
        Assert.Null(row.NotReachedUpTo);
        Assert.Equal(Reached.AddDays(3), row.ReachedOn);
    }

    [Fact]
    public void ANotReachedSummary_MapsToItsRow_WithTheHighestMultiplierOfferedAsTheBound()
    {
        var row = DarlingMcpPerfCastSaveTools.HeadroomRowOf("cpu", Summary(PerfCastHeadroomState.NotReached, null, 2.5, null));
        Assert.NotNull(row);
        Assert.Null(row.ReachedAtMultiplier);
        Assert.Equal(2.5, row.NotReachedUpTo);
        Assert.Null(row.ReachedOn);
    }

    [Fact]
    public void ANoDateSummary_MapsToItsRow_WithNoBoundAndNoDate()
    {
        var row = DarlingMcpPerfCastSaveTools.HeadroomRowOf("cpu", Summary(PerfCastHeadroomState.NoDate, null, 2.5, null));
        Assert.NotNull(row);
        Assert.Null(row.ReachedAtMultiplier);
        Assert.Null(row.NotReachedUpTo);
        Assert.Null(row.ReachedOn);
    }

    [Fact]
    public void ASummaryThatMeasuredNoUseToday_HasNoRow()
    {
        Assert.Null(DarlingMcpPerfCastSaveTools.HeadroomRowOf("cpu", Summary(PerfCastHeadroomState.NotReached, null, 1.0, null, todayUse: null)));
    }

    [Fact]
    public void AProjectionAt1xThatReachesTheLimitToday_Crosses_OnThatHoursWeekday_ByThatHour()
    {
        var decision = DarlingMcpPerfCastSaveTools.DecisionOf(Summary(PerfCastHeadroomState.ReachedAtToday, 1.0, 1.0, Reached), 1.0, LookaheadEnd);
        Assert.NotNull(decision);
        Assert.Equal("cpu_p95", decision.Metric);
        Assert.Equal(80.0, decision.Limit);
        Assert.True(decision.Crosses);
        Assert.Equal(Reached, decision.ByUtc);
        Assert.Equal("Tuesday", decision.Weekday);
        Assert.Equal("crosses 80% CPU on Tuesdays by 12-15 UTC", decision.Sentence);
    }

    [Theory]
    [InlineData(PerfCastHeadroomState.ReachedWithGrowth)]
    [InlineData(PerfCastHeadroomState.NotReached)]
    [InlineData(PerfCastHeadroomState.Quiet)]
    [InlineData(PerfCastHeadroomState.NoDate)]
    public void AProjectionAt1xThatDoesNotReachTheLimitToday_DoesNotCross_ByTheLookaheadEnd(PerfCastHeadroomState state)
    {
        var decision = DarlingMcpPerfCastSaveTools.DecisionOf(Summary(state, state == PerfCastHeadroomState.ReachedWithGrowth ? 1.4 : null, 2.5, null), 1.0, LookaheadEnd);
        Assert.NotNull(decision);
        Assert.False(decision.Crosses);
        Assert.Equal(LookaheadEnd, decision.ByUtc);
        Assert.Null(decision.Weekday);
        Assert.Equal("does not cross 80% CPU by 01-03 UTC", decision.Sentence);
    }

    [Fact]
    public void AWhatIfAt2x_HasNoDecision_EvenWhenItReachesTheLimit()
    {
        Assert.Null(DarlingMcpPerfCastSaveTools.DecisionOf(Summary(PerfCastHeadroomState.ReachedAtToday, 1.0, 2.5, Reached), 2.0, LookaheadEnd));
    }

    [Fact]
    public void TheConsumersNote_NamesEveryKindSavedWithNoRows_AndIsNullWhenNoneFailed()
    {
        Assert.Null(DarlingMcpPerfCastSaveTools.ConsumersNote([]));
        var note = DarlingMcpPerfCastSaveTools.ConsumersNote(["wait", "sqlserver_cpu", "other_cpu"]);
        Assert.NotNull(note);
        Assert.Contains("wait, sqlserver_cpu, other_cpu", note, StringComparison.Ordinal);
    }

    [Fact]
    public void TheSave_IsServedOnlyWithWritesOn_NeverToAnAgent_AndNotOnTheWebsReadRoute()
    {
        const string Tool = "save_perfcast_projection";
        Assert.True(DarlingMcpWritePolicy.IsWrite(Tool));
        Assert.Contains(Tool, DarlingMcpWritePolicy.NeverAgentTools);
        Assert.False(DarlingMcpWritePolicy.Effective.Off.Offers(Tool, DarlingMcpWritePolicy.AgentActionTools));
        Assert.False(new DarlingMcpWritePolicy.Effective(Writes: false, ServerAdmin: false, Investigations: true).Offers(Tool, DarlingMcpWritePolicy.AgentActionTools));
        Assert.True(new DarlingMcpWritePolicy.Effective(Writes: true, ServerAdmin: false).Offers(Tool, DarlingMcpWritePolicy.AgentActionTools));
        Assert.Contains(Tool, DarlingWebEndpoints.ExcludedToolNames);
    }
}
