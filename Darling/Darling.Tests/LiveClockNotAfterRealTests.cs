/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <see cref="LiveClock.NowNotAfterReal()"/> (#10422) is the earlier of the test clock and the real clock. The tests call the two-instant
/// overload it uses, so none sets the process-wide <c>DARLING_TEST_CLOCK_UTC</c> that other live classes read in parallel.
/// </summary>
public sealed class LiveClockNotAfterRealTests
{
    [Fact]
    public void ATestClockAheadOfTheRealClock_GivesTheRealClock_CutToTheSecond()
    {
        var real = new DateTime(2026, 12, 4, 23, 59, 58, 750, DateTimeKind.Utc);
        var ahead = new DateTime(2026, 12, 5, 0, 0, 5, DateTimeKind.Unspecified);

        var result = LiveClock.NowNotAfterReal(ahead, real);

        Assert.Equal(new DateTime(2026, 12, 4, 23, 59, 58), result);
        Assert.Equal(DateTimeKind.Unspecified, result.Kind);
    }

    [Fact]
    public void ATestClockBehindTheRealClock_GivesTheTestClock()
    {
        var real = new DateTime(2026, 12, 4, 12, 0, 0, 500, DateTimeKind.Utc);
        var behind = new DateTime(2026, 12, 4, 0, 30, 0, DateTimeKind.Unspecified);

        Assert.Equal(behind, LiveClock.NowNotAfterReal(behind, real));
    }

    [Fact]
    public void TheHourAndTheDate_ComeFromOneInstant_AcrossMidnight()
    {
        var real = new DateTime(2026, 12, 5, 0, 0, 1, 900, DateTimeKind.Utc);
        var ahead = new DateTime(2026, 12, 6, 0, 0, 5, DateTimeKind.Unspecified);

        var instant = LiveClock.NowNotAfterReal(ahead, real);

        Assert.Equal(new DateTime(2026, 12, 5), instant.Date);
        Assert.Equal(0, instant.Hour);
    }
}
