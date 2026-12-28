/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Ui;
using Xunit;

namespace Lite.Tests;

/// <summary>#13605: a failed read keeps the rows on screen only when they are of the range, database or object it asked for.</summary>
public sealed class ReadPartPickTests
{
    [Theory]
    [InlineData(1, 0)]
    [InlineData(7, 1)]
    public void AFailedRead_KeepsRowsOfTheSamePick_AndEmptiesRowsOfAnother(int daysAskedNext, int timesEmptied)
    {
        var emptied = 0;
        var part = new ReadPart(null, null, () => emptied++);
        part.Reading(("db", TimeRangeSpec.Relative(TimeSpan.FromHours(24))));
        part.Bound(serverId: 1, at: 1);

        part.Reading(("db", TimeRangeSpec.Relative(TimeSpan.FromDays(daysAskedNext))));
        part.Failed(serverId: 1, boundBefore: 1);

        Assert.Equal(timesEmptied, emptied);
    }

    /// <summary>#13830: a read of another database empties the panel before its answer. A refresh or another range of the same one keeps it.</summary>
    [Fact]
    public void AReadOfAnotherDrill_EmptiesThePanelAtOnce_AndOneOfTheSameDrillDoesNot()
    {
        var emptied = 0;
        var part = new ReadPart(null, null, () => emptied++);
        part.Reading("a, 7 days", "a");
        part.Bound(serverId: 1, at: 1);
        var before = emptied;
        Assert.Equal(1, emptied);

        part.Reading("a, 30 days", "a");
        Assert.Equal(before, emptied);

        part.Reading("b, 30 days", "b");
        Assert.Equal(before + 1, emptied);
    }
}
