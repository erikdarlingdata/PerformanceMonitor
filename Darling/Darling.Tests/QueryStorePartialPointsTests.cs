/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

public sealed class QueryStorePartialPointsTests
{
    private static readonly DateTime Ten = new(2026, 3, 10, 10, 0, 0, DateTimeKind.Unspecified);

    /// <summary>#13950: just after 10:00 the first run has stored rows of the new hour and has not ended yet, so the hour before is still marked. No pause, no note.</summary>
    [Fact]
    public void JustAfterTheHour_TheHourBeforeAndTheRunningOnesAreNotCounted()
    {
        (DateTime, DateTime?, double?)[] points = [(Ten.AddHours(-10), Ten.AddHours(14), 36000), (Ten.AddHours(-2), Ten.AddHours(-1), null), (Ten.AddHours(-1), Ten, 3360), (Ten, Ten.AddHours(1), 60)];

        Assert.Equal(0, QueryStorePartialPoints.Count(points, QueryStorePartialPoints.EndedBy(Ten.AddMinutes(2))));
    }

    /// <summary>#13950: the last point of a range in the past is counted, and so is one without an interval end.</summary>
    [Fact]
    public void APointThatEndedLongAgo_IsCounted_AlsoAsTheLastOne()
    {
        (DateTime, DateTime?, double?)[] points = [(Ten.AddHours(-2), null, 600), (Ten.AddHours(-1), Ten, 1800)];

        Assert.Equal(2, QueryStorePartialPoints.Count(points, QueryStorePartialPoints.EndedBy(Ten.AddHours(3))));
    }
}
