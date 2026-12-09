/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#11073: the plan risk section's spill_reach_note when the raw query stats floor reaches little or none of the lookback.</summary>
public sealed class PerfCastSpillReachNoteTests
{
    private static readonly DateTime End = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Start = End.AddDays(-28);

    [Fact]
    public void AFloorAtOrAfterAsOf_SaysNoSpillRowIsInReach()
    {
        var note = DarlingPlanRiskRead.SpillReachNote(End.AddHours(3), Start, End);

        Assert.NotNull(note);
        Assert.EndsWith("That is at or after as_of, so no spill row is in reach at this as_of, and no spill in the section's 672 hours is judged.", note, StringComparison.Ordinal);
        Assert.DoesNotContain("the last 0", note, StringComparison.Ordinal);
    }

    [Fact]
    public void TheFloorIsWordedLikeTheRestOfTheReply_AndTheNoteNamesNoRawTableInProse()
    {
        /* #11116: month-day and minute in UTC, not the round-trip form with seven fractional digits, and "raw query statistics" in words. */
        var floor = new DateTime(2026, 11, 25, 10, 8, 1, DateTimeKind.Utc).AddTicks(9706860);
        var note = DarlingPlanRiskRead.SpillReachNote(floor, Start, End);

        Assert.NotNull(note);
        Assert.StartsWith("Spills are read from the raw query statistics only, back to 11-25 10:08 UTC:", note, StringComparison.Ordinal);
        Assert.DoesNotContain("2026-11-25T", note, StringComparison.Ordinal);
        Assert.DoesNotContain("query_stats", note, StringComparison.Ordinal);
        Assert.Contains("the raw window that get_query_trend serves", note, StringComparison.Ordinal);
    }

    [Fact]
    public void AFloorUnderAnHourBeforeAsOf_SaysUnderAnHour()
    {
        var note = DarlingPlanRiskRead.SpillReachNote(End.AddMinutes(-20), Start, End);

        Assert.NotNull(note);
        Assert.EndsWith("They cover under an hour of the section's 672 hours, and a spill before that is not judged.", note, StringComparison.Ordinal);
    }

    [Fact]
    public void AFloorHoursBeforeAsOf_GivesTheHoursCovered()
    {
        var note = DarlingPlanRiskRead.SpillReachNote(End.AddHours(-5).AddMinutes(-10), Start, End);

        Assert.NotNull(note);
        Assert.EndsWith("They cover the last 5 of the section's 672 hours, and a spill before that is not judged.", note, StringComparison.Ordinal);
    }
}
