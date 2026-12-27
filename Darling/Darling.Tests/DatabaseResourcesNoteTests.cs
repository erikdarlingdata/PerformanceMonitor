/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Darling.Storage.FinOps;
using PerformanceMonitor.Darling.Viewer;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitor.Darling.Tests;

public sealed class DatabaseResourcesNoteTests
{
    /// <summary>#13617: the short line names every end of the window that the CPU figures leave out, not only the later one.</summary>
    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public void TheShortLine_NamesEachEndThatIsCut(bool startCut, bool endCut)
    {
        var start = new DateTime(2026, 12, 20, 4, 0, 0, DateTimeKind.Utc);
        var end = new DateTime(2026, 12, 26, 17, 0, 0, DateTimeKind.Utc);
        var note = DatabaseResourcesNote.From(
            new DarlingFinOpsDatabaseResourcesReader.CpuEdges(false, start, startCut ? start.AddMinutes(-30) : null, endCut ? end : null, false),
            TimeDisplayMode.UTC, ServerClock.FixedOffset(0));

        Assert.Equal(startCut, note.Text.Contains("2026-12-20 04:00", StringComparison.Ordinal));
        Assert.Equal(endCut, note.Text.Contains("2026-12-26 17:00", StringComparison.Ordinal));
    }

    /// <summary>#13381: where one list has a measured end and the other has none, the Viewer and the tool say both.</summary>
    [Fact]
    public void AnUnknownEnd_IsNamedBesideAKnownOne()
    {
        var start = new DateTime(2026, 12, 20, 0, 0, 0, DateTimeKind.Utc);
        var known = new DarlingFinOpsDatabaseResourcesReader.CpuEdges(true, start, null, start.AddDays(5), false);
        var both = known with { EndUnknown = true };
        var knownNote = DatabaseResourcesNote.From(known, TimeDisplayMode.UTC, ServerClock.FixedOffset(0));
        var bothNote = DatabaseResourcesNote.From(both, TimeDisplayMode.UTC, ServerClock.FixedOffset(0));

        Assert.StartsWith(knownNote.Text, bothNote.Text, StringComparison.Ordinal);
        Assert.NotEqual(knownNote.Text, bothNote.Text);
        Assert.NotEqual(knownNote.Detail, bothNote.Detail);
        Assert.Contains("2026-12-25 00:00", bothNote.Detail, StringComparison.Ordinal);
    }
}
