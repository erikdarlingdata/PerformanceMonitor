/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>#13506: the drags, the snap and the window of the time strip's selection, as the Viewer and Lite both compute them.</summary>
public sealed class StripSelectionTests
{
    /// <summary>One minute of a day, at either end of the strip and inside it: no drag throws, and none leaves the strip or turns over.</summary>
    [Theory]
    [InlineData(0, 1.0 / 1440)]
    [InlineData(0.01, 0.01 + 1.0 / 1440)]
    [InlineData(0.5, 0.5 + 1.0 / 1440)]
    [InlineData(1 - 1.0 / 1440, 1)]
    [InlineData(0, 1)]
    public void EveryDrag_OfASelectionOfAnyWidth_StaysAnOrderedPartOfTheStrip(double start, double end)
    {
        foreach (var delta in new[] { -2, -0.3, -0.001, 0, 0.001, 0.3, 2 })
        {
            var newStart = StripSelection.DragStart(start, end, delta);
            Assert.InRange(newStart, 0, end);
            Assert.True(newStart < end, $"start {newStart} at end {end}");

            var newEnd = StripSelection.DragEnd(start, end, delta);
            Assert.InRange(newEnd, start, 1);
            Assert.True(newEnd > start, $"end {newEnd} at start {start}");
        }

        Assert.Equal(start, StripSelection.DragStart(start, end, 0), 12);
        Assert.Equal(end, StripSelection.DragEnd(start, end, 0), 12);
        Assert.Equal(0, StripSelection.DragStart(start, end, -2));
        Assert.Equal(1, StripSelection.DragEnd(start, end, 2));
    }

    /// <summary>A selection a few pixels wide at the strip's left end, its middle, and its right end offers both handles and the middle.</summary>
    [Theory]
    [InlineData(0, 6)]
    [InlineData(400, 406)]
    [InlineData(794, 800)]
    [InlineData(100, 700)]
    public void BothHandlesAndTheMiddle_AreInReach_AtAnyWidth(double left, double right)
    {
        Assert.Equal(StripGrip.Start, StripSelection.GripAt(left, left, right, 20));
        Assert.Equal(StripGrip.Middle, StripSelection.GripAt((left + right) / 2, left, right, 20));
        Assert.Equal(StripGrip.End, StripSelection.GripAt(right, left, right, 20));
        Assert.Equal(StripGrip.None, StripSelection.GripAt(right + 21, left, right, 20));
    }

    private static readonly DateTime DayStart = new(2026, 10, 22, 10, 37, 20, DateTimeKind.Utc);
    private static readonly DateTime DayEnd = DayStart.AddDays(1);

    private static double At(DateTime at) => (double)(at - DayStart).Ticks / (DayEnd - DayStart).Ticks;

    /// <summary>The last hour of a day that ends at 10:37 holds the 09:00 bucket, so that is where the range starts. A reload of it changes nothing.</summary>
    [Fact]
    public void ASelection_IsTheWholeBucketsThatHoldIt_AndSnapsToItself()
    {
        var nine = new DateTime(2026, 10, 23, 9, 0, 0, DateTimeKind.Utc);
        Assert.Equal((nine, DayEnd), StripSelection.Snap(At(DayEnd.AddHours(-1)), 1, DayStart, DayEnd, 60));
        Assert.Equal((DayStart, DayEnd), StripSelection.Snap(0, 1, DayStart, DayEnd, 60));

        for (var hour = nine.AddHours(-20); hour < nine; hour = hour.AddHours(1))
        {
            Assert.Equal((hour, hour.AddHours(1)), StripSelection.Snap(At(hour), At(hour.AddHours(1)), DayStart, DayEnd, 60));
            Assert.Equal((hour, hour.AddHours(1)), StripSelection.Snap(At(hour.AddMinutes(20)), At(hour.AddMinutes(21)), DayStart, DayEnd, 60));
        }
    }

    /// <summary>A selection of one bucket stays one bucket wherever it is moved, and stops at both ends of the strip.</summary>
    [Fact]
    public void AMove_KeepsTheNumberOfBuckets_AndStaysInTheStrip()
    {
        var noon = new DateTime(2026, 10, 22, 12, 0, 0, DateTimeKind.Utc);
        (DateTime, DateTime) Moved(double hours) => StripSelection.Move(noon, noon.AddHours(1), TimeSpan.FromHours(hours), DayStart, DayEnd, 60);

        Assert.Equal((noon, noon.AddHours(1)), Moved(0.4));
        Assert.Equal((noon.AddHours(3), noon.AddHours(4)), Moved(2.7));
        Assert.Equal((DayStart, noon.AddHours(-1)), Moved(-30));
        Assert.Equal((noon.AddHours(22), DayEnd), Moved(30));
    }

    /// <summary>A jump to 30 minutes around a point ten minutes ago reaches past now, and the strip ends at now. A past range keeps its end.</summary>
    [Fact]
    public void TheStrip_EndsAtNow_WhenThePickedRangeReachesPastIt()
    {
        var now = DayStart.AddHours(5);
        Assert.Equal(now, StripSelection.WindowEnd(now.AddMinutes(-40), now.AddMinutes(20), now));
        Assert.Equal(now.AddMinutes(-5), StripSelection.WindowEnd(now.AddMinutes(-40), now.AddMinutes(-5), now));
    }

    /// <summary>
    /// Two hours of minutes, with nothing from minute 36 to minute 84: the line stops at the last minute before and starts at the first one after.
    /// The same buckets an hour apart, on a strip of hours, break in the same place.
    /// </summary>
    [Theory]
    [InlineData(1)]
    [InlineData(60)]
    public void AGapInCollection_IsJudgedByTheStripsOwnBuckets(int bucketMinutes)
    {
        var start = new DateTime(2026, 10, 22, 0, 0, 0, DateTimeKind.Utc);
        var filled = Enumerable.Range(0, 120).Select(i => start.AddMinutes(i * bucketMinutes)).ToList();
        var real = filled.Where((_, i) => i is < 36 or >= 84).ToList();

        Assert.Equal(new[] { (0, 36), (84, 36) }, StripGaps.RunsOverFilledBuckets(filled, real, bucketMinutes));
    }
}
