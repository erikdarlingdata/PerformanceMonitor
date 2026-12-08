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
/// last refresh, and a refresh somebody asked for always runs. A minimized window skips the tick only when the alert engine is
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

    [Fact]
    public void TickWithNoRoundEver_DoesNotRunAfterTheFirstRefresh()
    {
        var gate = new OverviewRefreshGate();
        gate.NoteRefresh(null);

        Assert.False(Tick(gate, round: null));
        Assert.True(Tick(gate, Round1));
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
