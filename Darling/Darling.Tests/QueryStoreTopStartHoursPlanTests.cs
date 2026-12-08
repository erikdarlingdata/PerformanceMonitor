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
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10929: which collection hours the interval-start-hour read takes from the hourly summary, which it reads from the wide table, and where its
/// partial edges are (<see cref="QueryStoreTopStartHours.Segment"/>).
/// </summary>
public sealed class QueryStoreTopStartHoursPlanTests
{
    private static readonly TimeSpan Reach = TimeSpan.FromHours(3);
    private static readonly TimeSpan Day = TimeSpan.FromDays(1);

    /// <summary>A "now" far after every window here, so the needed hours end at <c>E + reach</c>.</summary>
    private static readonly DateTime Later = new(2026, 3, 1, 0, 0, 0);

    private static DateTime H(int day, int hour) => new(2026, 1, day, hour, 0, 0);

    private static IEnumerable<DateTime> Hours(DateTime from, DateTime to)
    {
        for (var h = from; h < to; h = h.AddHours(1))
        {
            yield return h;
        }
    }

    [Fact]
    public void AWindowWithPartialEdges_HasItsWholeHoursInside_AndBothEdges()
    {
        var start = H(13, 10).AddMinutes(17);
        var end = H(14, 10).AddMinutes(17);
        var plan = QueryStoreTopStartHours.Segment(start, end, Later, Reach, Day, Hours(H(13, 0), H(15, 0)))!;

        Assert.Equal(H(13, 11), plan.S);
        Assert.Equal(H(14, 10), plan.E);
        Assert.True(plan.LeadingEdge);
        Assert.True(plan.TrailingEdge);
        /* The collection hours are S - 1 h to E + reach: an interval is collected after it starts (an hour of slack) and written last within the reach. */
        Assert.Equal(H(13, 10), plan.NeededStart);
        Assert.Equal(H(14, 13), plan.NeededEnd);
        Assert.Equal(Hours(H(13, 10), H(14, 13)), plan.SummaryHours);
        Assert.Empty(plan.WideRuns);
        Assert.Equal(0, plan.WideHours);
    }

    [Fact]
    public void AWindowOnTheHour_HasNoEdge()
    {
        var plan = QueryStoreTopStartHours.Segment(H(13, 12), H(14, 12), Later, Reach, Day, Hours(H(13, 0), H(15, 0)))!;

        Assert.False(plan.LeadingEdge);
        Assert.False(plan.TrailingEdge);
        Assert.Equal(H(13, 12), plan.S);
        Assert.Equal(H(14, 12), plan.E);
    }

    [Fact]
    public void AWindowInsideOneHour_HasNoPlan()
    {
        Assert.Null(QueryStoreTopStartHours.Segment(H(13, 10).AddMinutes(5), H(13, 10).AddMinutes(55), Later, Reach, Day, Hours(H(13, 0), H(15, 0))));
        Assert.Null(QueryStoreTopStartHours.Segment(H(13, 10).AddMinutes(5), H(13, 11).AddMinutes(30), Later, Reach, Day, Hours(H(13, 0), H(15, 0))));
    }

    [Fact]
    public void AStaleHourInTheMiddle_IsItsOwnWideRun_AndTouchingWideHoursMerge()
    {
        var valid = Hours(H(13, 0), H(15, 0)).Where(h => h != H(13, 15) && h != H(13, 20) && h != H(13, 21));
        var plan = QueryStoreTopStartHours.Segment(H(13, 12), H(14, 12), Later, Reach, Day, valid)!;

        Assert.Equal(new (DateTime, DateTime?)[] { (H(13, 15), H(13, 16)), (H(13, 20), H(13, 22)) }, plan.WideRuns);
        Assert.DoesNotContain(H(13, 15), plan.SummaryHours);
        Assert.Equal(3, plan.WideHours);
        Assert.Equal("25 summary hours, 3 wide hours", QueryStoreTopStartHours.Reason(plan));
    }

    [Fact]
    public void AWindowEndingNow_LeavesTheLastWideRunOpen()
    {
        /* Built through 12:00, the call at 14:20: the needed hours reach the current hour, so 13:00 on is one open run. */
        var now = H(14, 14).AddMinutes(20);
        var plan = QueryStoreTopStartHours.Segment(now.AddHours(-24), now, now, Reach, Day, Hours(H(13, 0), H(14, 13)))!;

        Assert.Equal(H(14, 15), plan.NeededEnd);
        Assert.Equal(new (DateTime, DateTime?)[] { (H(14, 13), null) }, plan.WideRuns);
        Assert.Equal(new[] { H(14, 13) }, QueryStoreTopStartHours.RangeValues(plan));
    }

    [Fact]
    public void AWindowInThePast_EndsItsNeededHoursAtTheReach_AndItsLastRunIsBounded()
    {
        var plan = QueryStoreTopStartHours.Segment(H(13, 12), H(14, 12), Later, Reach, Day, Hours(H(13, 0), H(14, 13)))!;

        Assert.Equal(H(14, 15), plan.NeededEnd);
        Assert.Equal(new (DateTime, DateTime?)[] { (H(14, 13), H(14, 15)) }, plan.WideRuns);
        Assert.Equal(new[] { H(14, 13), H(14, 15) }, QueryStoreTopStartHours.RangeValues(plan));
    }

    [Fact]
    public void WithNoValidHour_NothingIsTheSummarys()
    {
        var plan = QueryStoreTopStartHours.Segment(H(13, 12), H(14, 12), Later, Reach, Day, Array.Empty<DateTime>())!;

        Assert.False(plan.UsesSummary);
        Assert.Equal(new (DateTime, DateTime?)[] { (H(13, 11), H(14, 15)) }, plan.WideRuns);
    }
}
