/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #13201: a baseline the store holds only in part is named with its start. One held in full, held not at all, shortened only by the
/// window's own length, or of unknown start is not.
/// </summary>
public sealed class ViewerComparisonHeldPartTests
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
        var baseline = ViewerServerTab.ShiftComparisonRange(1, end.AddHours(-windowHours), end)!.Value;
        Assert.Equal(24, (baseline.To - baseline.From).TotalHours, 6);
        DateTime? dataStart = startsAfter is { } after ? baseline.From.AddHours(after) : null;

        var heldFrom = ComparisonBaselineNote.HeldFrom(hasBaselineRows, baseline, dataStart, RawWindowFloor.IsTruncated);

        Assert.Equal(heldInPart ? dataStart : null, heldFrom);
        Assert.Contains("03-09 09:00", ComparisonBaselineNote.PartlyHeld("03-09 09:00"), StringComparison.Ordinal);
    }

    /// <summary>A steady query reads 0 percent over the held hours, and one with no executions in the held part stays NEW. Rows need Windows.</summary>
    [Fact]
    public void ABaselineHeldInPart_StampsItsHeldHours_AndAFullOneKeepsItsOwn()
    {
        var end = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var current = (From: end.AddHours(-24), To: end);
        var baseline = (From: end.AddHours(-48), To: end.AddHours(-24));
        QueryStatsComparisonItem[] items = [new() { ExecutionCount = 240, BaselineExecutionCount = 80 }, new() { ExecutionCount = 5 }];
        ComparisonItemBase.StampWindows(items, current.From, current.To, baseline.From, baseline.To);
        string? Note(DateTime dataStart) =>
            ComparisonBaselineNote.StampHeldPart(items, current, baseline, dataStart, RawWindowFloor.IsTruncated, time => time.ToString("O", CultureInfo.InvariantCulture));

        Assert.Null(Note(baseline.From));
        Assert.Equal(24, items[0].BaselineWindowHours, 6);

        Assert.Contains(baseline.From.AddHours(16).ToString("O", CultureInfo.InvariantCulture), Note(baseline.From.AddHours(16)), StringComparison.Ordinal);
        Assert.Equal(0.0, items[0].ExecutionDeltaPct!.Value, 6);
        Assert.True(items[1].IsNew);

        /* #13253: with no baseline row at all, NEW waits for the verdict and stands only for a baseline that was watched and is held. */
        QueryStatsComparisonItem[] alone = [new() { ExecutionCount = 5, AvgReads = 1, BaselineAvgReads = 0 }];
        Assert.Equal("banner", ComparisonBaselineNote.Bind("banner", alone));
        Assert.Equal("", alone[0].StatusBadge);
        foreach (var kind in Enum.GetValues<WatchKind>())
        {
            ComparisonBaselineNote.NoteEmpty(alone, new WatchVerdict(kind, "why"));
            Assert.Equal(kind == WatchKind.AllClear ? "NEW" : "", alone[0].StatusBadge);
        }

        ComparisonBaselineNote.NoteEmpty(alone, new WatchVerdict(WatchKind.AllClear, null), "later");
        Assert.False(alone[0].IsNew);
    }
}
