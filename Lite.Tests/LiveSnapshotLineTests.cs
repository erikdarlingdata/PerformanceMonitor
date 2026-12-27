/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Ui;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13614: a live snapshot gives way to a time range picked after the click, never to an automatic refresh, and says so.</summary>
public sealed class LiveSnapshotLineTests
{
    private static readonly DateTime Day = new(2026, 11, 1);

    [Fact]
    public void OnlyARangeAPersonPickedAfterThePress_TakesTheSnapshotsPlace()
    {
        var reads = new StripGridReads();
        var line = new LiveSnapshotLine(reads);
        reads.BeginPick();
        line.Start("last 4 hours");
        Assert.True(reads.BeginLoad(Day, Day.AddDays(1)).TakeGrid());
        reads.BeginPick(carried: true);
        Assert.True(line.IsStillWanted("last 4 hours"));
        Assert.False(line.IsStillWanted("last 1 hour"));

        reads.BeginPick();
        Assert.False(line.IsStillWanted("last 4 hours"));

        line.Start("last 4 hours");
        Assert.True(line.IsStillWanted("last 4 hours"));
    }

    [Fact]
    public void ADroppedSnapshotsSentence_OutlivesTheReadThatReplacedIt_AndEndsWithTheNextOne()
    {
        var reads = new StripGridReads();
        var line = new LiveSnapshotLine(reads);
        line.Start(null);
        var drill = reads.BeginLoad(Day, Day.AddDays(1));
        line.EndWithoutRows(LiveSnapshotLine.RangeChanged);
        line.StoredRows(drill, "Drill-down");
        Assert.StartsWith("Drill-down", line.Text, StringComparison.Ordinal);
        Assert.EndsWith(LiveSnapshotLine.RangeChanged, line.Text, StringComparison.Ordinal);

        line.StoredRows(reads.BeginPick(carried: true), carried: true);
        Assert.Equal(LiveSnapshotLine.RangeChanged, line.Text);

        line.StoredRows(reads.BeginLoad(Day, Day.AddDays(1)));
        Assert.Equal("", line.Text);
    }

    [Fact]
    public void TheLine_SaysTheSnapshotRuns_AcrossARefresh_UntilItsRowsAreDrawn()
    {
        var reads = new StripGridReads();
        var line = new LiveSnapshotLine(reads);
        line.Start(null);
        var running = line.Text;
        Assert.NotEqual("", running);
        line.StoredRows(reads.BeginLoad(Day, Day.AddDays(1)));
        Assert.Equal(running, line.Text);
        line.LiveRows("LIVE");
        Assert.Equal("LIVE", line.Text);
    }
}
