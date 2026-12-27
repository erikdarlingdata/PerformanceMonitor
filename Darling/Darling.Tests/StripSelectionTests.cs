/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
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
}
