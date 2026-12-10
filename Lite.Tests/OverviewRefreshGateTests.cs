/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #10946: the status timer's 30-second tick runs the Overview refresh only when a collector round has finished since the
/// last refresh or the time floor has passed (a stopped collection loop still re-bands the card and runs the alert sweep),
/// and a refresh somebody asked for always runs. A minimized window skips the tick only when the alert engine is
/// off, because the alert sweep runs inside the refresh and a tray-minimized Lite has to keep alerting.
/// </summary>
public sealed class OverviewRefreshGateTests
{
    private static readonly DateTime Round1 = new(2026, 12, 7, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime Round2 = Round1.AddMinutes(1);

    private static bool Tick(OverviewRefreshGate gate, DateTime? round, bool minimized = false, bool alerts = true) =>
        gate.ShouldRun(manual: false, windowMinimized: minimized, alertsEnabled: alerts, round);

    [Fact]
    public void FirstTick_Runs_EvenWithNoRoundYet()
    {
        Assert.True(Tick(new OverviewRefreshGate(), round: null));
    }

    [Fact]
    public void TickWithNoNewRound_DoesNotRun_AndTickAfterANewRound_Does()
    {
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(Round1);

        Assert.False(Tick(gate, Round1));
        Assert.False(Tick(gate, Round1));
        Assert.True(Tick(gate, Round2));
    }

    /// <summary>A clock the test moves by hand, so the floor needs no sleep.</summary>
    private sealed class FakeClock
    {
        public DateTime Now { get; set; } = Round1;
        public Func<DateTime> AsFunc => () => Now;
    }

    [Fact]
    public void StoppedLoop_StillRefreshesOnceTheFloorPasses_AndNotBefore()
    {
        /* Paused, local database down, every pass failing or a wedged pass: the round never moves, and the card's
           freshness band and the alert sweep still have to run against the clock. */
        var clock = new FakeClock();
        var gate = new OverviewRefreshGate(clock.AsFunc);
        gate.NoteRefresh(Round1);

        clock.Now += OverviewRefreshGate.Floor - TimeSpan.FromSeconds(1);
        Assert.False(Tick(gate, Round1));

        clock.Now += TimeSpan.FromSeconds(1);
        Assert.True(Tick(gate, Round1));
    }

    [Fact]
    public void StoppedLoopWithNoRoundEver_StillRefreshesOnceTheFloorPasses()
    {
        var clock = new FakeClock();
        var gate = new OverviewRefreshGate(clock.AsFunc);
        gate.NoteRefresh(null);

        clock.Now += TimeSpan.FromSeconds(30);
        Assert.False(Tick(gate, round: null));

        clock.Now += TimeSpan.FromSeconds(30);
        Assert.True(Tick(gate, round: null));
    }

    [Fact]
    public void Floor_CountsFromTheLastRefresh_AndResetsOnEachOne()
    {
        var clock = new FakeClock();
        var gate = new OverviewRefreshGate(clock.AsFunc);
        gate.NoteRefresh(Round1);

        clock.Now += TimeSpan.FromSeconds(45);
        Assert.False(Tick(gate, Round1));

        /* A refresh the round triggered restarts the floor, so 45 more seconds is still inside it. */
        Assert.True(Tick(gate, Round2));
        gate.NoteRefresh(Round2);
        clock.Now += TimeSpan.FromSeconds(45);
        Assert.False(Tick(gate, Round2));

        clock.Now += TimeSpan.FromSeconds(15);
        Assert.True(Tick(gate, Round2));
        gate.NoteRefresh(Round2);
        Assert.False(Tick(gate, Round2));
    }

    [Fact]
    public void MinimizedWindowWithAlertsOff_SkipsTheTick_EvenPastTheFloor()
    {
        var clock = new FakeClock();
        var gate = new OverviewRefreshGate(clock.AsFunc);
        gate.NoteRefresh(Round1);

        clock.Now += TimeSpan.FromMinutes(10);
        Assert.False(Tick(gate, Round1, minimized: true, alerts: false));
    }

    [Fact]
    public void MinimizedWindowWithAlertsOn_StillRefreshesPastTheFloor_WithNoNewRound()
    {
        var clock = new FakeClock();
        var gate = new OverviewRefreshGate(clock.AsFunc);
        gate.NoteRefresh(Round1);

        clock.Now += OverviewRefreshGate.Floor;
        Assert.True(Tick(gate, Round1, minimized: true, alerts: true));
    }

    [Fact]
    public void ManualRefresh_AlwaysRuns_EvenWithNoNewRoundAndAMinimizedWindowWithAlertsOff()
    {
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(Round1);

        Assert.True(gate.ShouldRun(manual: true, windowMinimized: true, alertsEnabled: false, Round1));
    }

    [Fact]
    public void MinimizedWindowWithAlertsOff_SkipsTheTick_EvenAfterANewRound()
    {
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(Round1);

        Assert.False(Tick(gate, Round2, minimized: true, alerts: false));
    }

    [Fact]
    public void RoundThatFinishedWhileMinimized_RefreshesOnTheFirstTickAfterRestore()
    {
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(Round1);

        Assert.False(Tick(gate, Round2, minimized: true, alerts: false));
        Assert.True(Tick(gate, Round2, minimized: false, alerts: false));
    }

    [Fact]
    public void MinimizedWindowWithAlertsOn_StillRefreshesOncePerRound_ForTheAlertSweep()
    {
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(Round1);

        Assert.False(Tick(gate, Round1, minimized: true, alerts: true));
        Assert.True(Tick(gate, Round2, minimized: true, alerts: true));
    }

    [Fact]
    public void RoundThatFinishesDuringARefresh_IsPickedUpByTheNextTick()
    {
        /* The refresh records the round it read BEFORE its queries ran. */
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(Round1);

        Assert.True(Tick(gate, Round2));
    }

    [Fact]
    public void FailedRefresh_IsRetriedByTheNextTick_WithNoNewRound()
    {
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(Round1);
        gate.Forget();

        Assert.True(Tick(gate, Round1));
    }
}
