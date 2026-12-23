/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12943: an empty PostgreSQL grid's healthy note holds only for a range the store holds. A guard: the helper is new, so
/// these cannot fail on the base; <see cref="ViewerPostgresRangeNoteLiveTests"/> is the test that does.
/// </summary>
public sealed class ViewerPostgresRangeNoteTests
{
    private const string Short = "quiet";
    private const string Full = "quiet, at length";

    private static readonly DateTime End = new(2026, 3, 10, 12, 0, 0);
    private static readonly DateTime Start = End.AddDays(-7);

    private static (string Short, string Full) Note((bool Failed, DateTime? Start) probe, DateTime start) =>
        ViewerServerTab.PgRangeNote(probe, start, End, Short, Full);

    [Fact]
    public void AHeldRange_KeepsTheSentences()
    {
        var probe = (Failed: false, Start: (DateTime?)Start);

        Assert.Equal(PgRangeCoverage.Held, ViewerServerTab.PgCoverageOf(probe, Start, End));
        Assert.Equal((Short, Full), Note(probe, Start));
    }

    [Fact]
    public void APartlyHeldRange_SpeaksForTheHeldPart()
    {
        var probe = (Failed: false, Start: (DateTime?)Start.AddDays(3));
        var note = Note(probe, Start);

        Assert.Equal(PgRangeCoverage.PartlyHeld, ViewerServerTab.PgCoverageOf(probe, Start, End));
        Assert.NotEqual(Short, note.Short);
        Assert.EndsWith(Short, note.Short, StringComparison.Ordinal);
        Assert.EndsWith(Full, note.Full, StringComparison.Ordinal);
    }

    /// <summary>The probe answers null for purged rows, and for a range with no run of the collector (never ran, or a server added after it).</summary>
    [Fact]
    public void NoStartInAProbedRange_IsNotHeld_AndSaysNoAllClear()
    {
        var probe = (Failed: false, Start: (DateTime?)null);
        var note = Note(probe, Start);

        Assert.Equal(PgRangeCoverage.NotHeld, ViewerServerTab.PgCoverageOf(probe, Start, End));
        Assert.DoesNotContain(Short, note.Short, StringComparison.Ordinal);
        Assert.DoesNotContain(Full, note.Full, StringComparison.Ordinal);
    }

    [Fact]
    public void AFailedProbe_IsUnknown_NotTheSameAsNotHeld()
    {
        var failed = (Failed: true, Start: (DateTime?)null);

        Assert.Equal(PgRangeCoverage.Unknown, ViewerServerTab.PgCoverageOf(failed, Start, End));
        Assert.DoesNotContain(Short, Note(failed, Start).Short, StringComparison.Ordinal);
        Assert.NotEqual(Note((false, null), Start), Note(failed, Start));
    }

    /// <summary>A window within the truncation slack is not probed, so its null answer says nothing about the rows.</summary>
    [Fact]
    public void AWindowTooShortToProbe_KeepsTheSentences() =>
        Assert.Equal((Short, Full), Note((false, null), End.AddMinutes(-60)));
}
