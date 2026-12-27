/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #13201: a baseline the store holds only in part is named with its start. One held in full, held not at all, shortened only by the
/// window's own length, or of unknown start is not.
/// </summary>
public sealed class ComparisonHeldPartTests
{
    /* startsAfter is where the server's data starts, in hours after the baseline's start. Null is a start that could not be read. */
    [Theory]
    [InlineData(24, null, true, false)]
    [InlineData(24, -30.0, true, false)]
    [InlineData(24, 1.0, true, false)]
    [InlineData(24, 16.0, true, true)]
    [InlineData(24, 16.0, false, false)]
    [InlineData(24, 24.0, true, false)]
    [InlineData(168, -30.0, true, false)]
    [InlineData(168, 16.0, true, true)]
    public void OnlyABaselineHeldInPart_IsNamedWithItsStart(int windowHours, double? startsAfter, bool hasBaselineRows, bool heldInPart)
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var baseline = ServerTab.ShiftComparisonRange(1, end.AddHours(-windowHours), end)!.Value;
        Assert.Equal(24, (baseline.To - baseline.From).TotalHours, 6);
        DateTime? dataStart = startsAfter is { } after ? baseline.From.AddHours(after) : null;

        var heldFrom = ComparisonBaselineNote.HeldFrom(hasBaselineRows, baseline, dataStart, (floor, from) => McpQueryTools.IsWindowTruncated(floor, from));

        Assert.Equal(heldInPart ? dataStart : null, heldFrom);
        Assert.Contains("03-09 09:00", ComparisonBaselineNote.PartlyHeld("03-09 09:00"), StringComparison.Ordinal);
    }

    /// <summary>
    /// #13522: a query of the baseline alone is GONE, with its -100 percent, only when the whole current range was watched. A verdict never moves a row.
    /// The queries that ran compare executions per hour over the one stretch that was watched, and not at all when its length is not known.
    /// </summary>
    [Fact]
    public void AQueryOfTheBaselineAlone_IsGoneOnlyWhenTheRangeWasWatched()
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        List<QueryStatsComparisonItem> Rows()
        {
            List<QueryStatsComparisonItem> rows =
            [
                new() { ExecutionCount = 60, AvgDurationMs = 2, AvgCpuMs = 2, AvgReads = 2, BaselineExecutionCount = 240, BaselineAvgDurationMs = 1, BaselineAvgCpuMs = 1, BaselineAvgReads = 1 },
                new() { AvgReads = 0, BaselineExecutionCount = 240, BaselineAvgDurationMs = 1, BaselineAvgCpuMs = 1, BaselineAvgReads = 1 },
            ];
            ComparisonItemBase.StampWindows(rows, end.AddHours(-24), end, end.AddHours(-48), end.AddHours(-24));
            ComparisonBaselineNote.Bind("banner", rows);
            return rows;
        }

        foreach (var kind in Enum.GetValues<WatchKind>())
        {
            var rows = Rows();
            var (ran, alone) = (rows[0], rows[1]);
            Assert.Equal(("", 2), (alone.StatusBadge, alone.SortGroup));
            var note = ComparisonBaselineNote.NoteCurrent(rows, new WatchVerdict(kind, "why."));

            var watched = kind == WatchKind.AllClear;
            Assert.Equal((watched, watched ? "GONE" : "", 2), (alone.IsGone, alone.StatusBadge, alone.SortGroup));
            double? change = watched ? -100 : null;
            Assert.Equal((change, change, change, change), (alone.DurationDeltaPct, alone.CpuDeltaPct, alone.ReadsDeltaPct, alone.ExecutionDeltaPct));
            Assert.Equal((watched, (double?)100), (note is null, ran.DurationDeltaPct));
            Assert.True(watched || note!.Contains("why.", StringComparison.Ordinal));
        }

        /* Six hours of the range watched without a gap: 60 executions in them are the 240 of a day. */
        var six = Rows();
        ComparisonBaselineNote.NoteCurrent(six, new WatchVerdict(WatchKind.PartlyWatched, "why.") { FromUtc = end.AddHours(-6), ToUtc = end });
        Assert.Equal((0.0, null), (Math.Round(six[0].ExecutionDeltaPct!.Value, 6), six[1].ExecutionDeltaPct));
        var gap = Rows();
        ComparisonBaselineNote.NoteCurrent(gap, new WatchVerdict(WatchKind.PartlyWatched, "why.") { FromUtc = end.AddHours(-6), ToUtc = end, LongestGap = TimeSpan.FromHours(2) });
        Assert.Null(gap[0].ExecutionDeltaPct);
    }
}
