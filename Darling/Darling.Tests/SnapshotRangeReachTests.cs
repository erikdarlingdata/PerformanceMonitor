/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Collectors;
using Xunit;

namespace Darling.Tests;

/// <summary>#13720: what the run notes of a range prove about the databases that were asked for.</summary>
public sealed class SnapshotRangeReachTests
{
    private static string Failed(int attempted, params string[] names) =>
        EnumeratedCollectorDriver.BuildPartialFailureNote(names.Length, attempted, names, "timeout")!;

    [Fact]
    public void EveryRunMissed_NeedsEveryPickedDatabaseNamedInEveryRun()
    {
        var one = Failed(5, "PmTwo");
        Assert.True(SnapshotRangeReach.Of([(one, 60)], ["pmtwo"]).EveryRunMissed);
        Assert.False(SnapshotRangeReach.Of([(one, 60)], ["PmTwo", "PmOne"]).EveryRunMissed);
        Assert.False(SnapshotRangeReach.Of([(one, 60)], []).EveryRunMissed);
        Assert.False(SnapshotRangeReach.Of([], ["PmTwo"]).EveryRunMissed);

        var some = SnapshotRangeReach.Of([(one, 14), (null, 46)], ["PmTwo"]);
        Assert.False(some.EveryRunMissed);
        Assert.Contains("PmTwo", some.Text, StringComparison.Ordinal);
        Assert.Contains("14 of 60", some.Text, StringComparison.Ordinal);
        Assert.Null(SnapshotRangeReach.Of([(one, 14), (null, 46)], ["PmOne"]).Text);
    }

    [Fact]
    public void ARunWhoseMissedDatabasesAreNotAllKnown_CountsForAPickItDoesNotName()
    {
        var five = Failed(9, "A1", "A2", "A3", "A4", "A5");
        Assert.True(SnapshotRangeReach.Of([(five, 3)], ["A2"]).EveryRunMissed);
        var unknown = SnapshotRangeReach.Of([(five, 3), (null, 1)], ["A5"]);
        Assert.False(unknown.EveryRunMissed);
        Assert.Contains("3 of 4", unknown.Text, StringComparison.Ordinal);

        var stopped = SnapshotRangeReach.Of([(PassBudget.StopNote(45, 3, 1200), 12), (null, 48)], ["PmTwo"]);
        Assert.False(stopped.EveryRunMissed);
        Assert.Contains("12 of 60", stopped.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void NotesThatAreOnlyCounters_LeaveNothingOut() =>
        Assert.Equal(SnapshotRangeReach.Complete, SnapshotRangeReach.Of([("[rows_read=12]", 5), (null, 55)], []));
}
