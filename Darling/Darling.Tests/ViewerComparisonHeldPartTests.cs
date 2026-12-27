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

    /// <summary>#13313: the first stored row is named for a baseline that ended before it and is gone, and for no other.</summary>
    [Fact]
    public void ABaselineThatIsWhollyGone_NamesTheFirstStoredRow()
    {
        var to = new DateTime(2026, 3, 10, 17, 0, 0, DateTimeKind.Unspecified);
        var baseline = (From: to.AddHours(-24), To: to);
        string Words(WatchKind kind, DateTime? dataStart)
        {
            var verdict = new WatchVerdict(kind, "why.");
            var stored = ComparisonBaselineNote.StoredFrom(verdict, baseline, dataStart)?.ToString("O", CultureInfo.InvariantCulture);
            return ComparisonBaselineNote.EmptyBaseline(verdict, heldFrom: null, storedFrom: stored);
        }

        var first = to.AddDays(5);
        var named = first.ToString("O", CultureInfo.InvariantCulture);
        Assert.Contains(named, Words(WatchKind.NotHeld, first), StringComparison.Ordinal);
        Assert.Equal(Words(WatchKind.NotHeld, null), Words(WatchKind.NotHeld, to.AddHours(-1)));
        foreach (var kind in new[] { WatchKind.AllClear, WatchKind.NotWatched, WatchKind.EveryRunFailed, WatchKind.PartlyWatched, WatchKind.Unknown })
        {
            Assert.DoesNotContain(named, Words(kind, first), StringComparison.Ordinal);
        }
    }

    /// <summary>#13313: over rows of the current range the strip's sentence about an empty range is hidden. A failed strip read still shows.</summary>
    [Theory]
    [InlineData("The run history no longer covers this range.", true, false)]
    [InlineData("The run history no longer covers this range.", false, true)]
    [InlineData(ViewerServerTab.StripNotLoadedText, true, true)]
    public void AStripSentence_StandsOverRowsOfTheRange_OnlyForAFailedRead(string sentence, bool rangeHasRows, bool stands) =>
        Assert.Equal(stands, ComparisonBaselineNote.StripSentenceStands(sentence, rangeHasRows));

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

        /* #13437: whole intervals from an hour in: too little is missing to report, and the length is still that of the counted ones. */
        Assert.Equal("", ComparisonBaselineNote.StampHeldPart(items, current, baseline, baseline.From.AddHours(1), RawWindowFloor.IsTruncated, time => "", wholeIntervals: true));
        Assert.Equal(23, items[0].BaselineWindowHours, 6);

        /* A database with a window of its own that ends two hours earlier: its held length ends there too. */
        QueryStatsComparisonItem[] late = [new() { ExecutionCount = 240, BaselineExecutionCount = 210 }];
        ComparisonItemBase.StampWindows(late, current.From.AddHours(-2), current.To.AddHours(-2), baseline.From.AddHours(-2), baseline.To.AddHours(-2));
        ComparisonBaselineNote.StampHeldPart(late, current, baseline, baseline.From.AddHours(1), RawWindowFloor.IsTruncated, time => "", wholeIntervals: true);
        Assert.Equal((24d, 21d), (late[0].WindowHours, late[0].BaselineWindowHours));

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
