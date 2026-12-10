/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitorLite.Controls;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #4766: a chart drill opens a window of real minutes around the clicked point. The drills used to add the minutes
/// to the server's wall clock, so on a US Eastern server a click at 03:10 on 8 March (the day the clock skips
/// 02:00-03:00) got 02:40 for its start, a time that never happened. It converts to 07:40 UTC, the same instant as
/// the end (03:40), and the drill window was empty. The charts now plot the UTC instant, so the point clicked is the
/// centre as it is, and <see cref="ServerTab.GetDrillWindow"/> steps that instant and hands the pair on as UTC.
///
/// <para>The drills are WPF handlers this suite does not instantiate, so the wiring is a source pin; the invariant
/// it protects is a pure test on the method they call.</para>
/// </summary>
public sealed class ServerTabDrillWindowTests
{
    /* US Eastern is the server the old drills failed on: the zone wins over the winter offset. Spring-forward 2026 is
       8 March at 07:00 UTC and the fall-back is 1 November at 06:00 UTC. A chart X is the UTC instant, so a click is
       given as one. */
    private static ServerClock Eastern() => ServerClock.Resolve("Eastern Standard Time", -300);

    private static DateTime At(int year, int month, int day, int hour, int minute) =>
        new(year, month, day, hour, minute, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// The click that failed: 03:10 on the spring-forward day, which is 07:10 UTC. The window is an hour of real time,
    /// from 06:40 UTC (01:40 EST, before the change) to 07:40 UTC (03:40 EDT, after it), exactly an hour apart.
    /// </summary>
    [Fact]
    public void AClickJustAfterTheSpringForward_KeepsSixtyRealMinutes()
    {
        var center = At(2026, 3, 8, 7, 10);   /* 03:10 EDT */

        var (from, to) = ServerTab.GetDrillWindow(center, 30, 30);

        Assert.Equal(At(2026, 3, 8, 6, 40), from);
        Assert.Equal(At(2026, 3, 8, 7, 40), to);
        Assert.Equal(TimeSpan.FromMinutes(60), to - from);
    }

    /// <summary>
    /// The shape this replaced, for contrast: 30 minutes of wall clock before 03:10 is 02:40, which is inside the
    /// skipped hour and converts to the same instant as 03:40. Nothing in the drill's window survived.
    /// </summary>
    [Fact]
    public void WallClockArithmetic_AcrossTheSkippedHour_GivesAnEmptyWindow()
    {
        var clock = Eastern();
        var click = At(2026, 3, 8, 3, 10);

        var from = clock.ToUtc(click.AddMinutes(-30));
        var to = clock.ToUtc(click.AddMinutes(30));

        Assert.Equal(At(2026, 3, 8, 7, 40), from);
        Assert.Equal(from, to);
    }

    /// <summary>An ordinary date: half an hour of wall clock either side.</summary>
    [Fact]
    public void AnOrdinaryClick_GivesHalfAnHourEitherSide()
    {
        var center = At(2026, 6, 15, 16, 0);   /* 12:00 EDT */

        var (from, to) = ServerTab.GetDrillWindow(center, 30, 30);

        Assert.Equal(At(2026, 6, 15, 15, 30), from);
        Assert.Equal(At(2026, 6, 15, 16, 30), to);
    }

    /// <summary>
    /// The heatmap passes its bucket's UTC instant and a 5-before, 10-after window, and the ends read back as the
    /// instants 5 minutes before and 10 after. A bucket at 07:05 UTC on the spring-forward day starts exactly at the
    /// change; one at 07:02 UTC starts before it, where wall-clock arithmetic (03:02 less 5 minutes is 02:57, a time
    /// that never happened) reads back an hour late.
    /// </summary>
    [Theory]
    [InlineData(7, 5, 7, 0, 7, 15)]
    [InlineData(7, 2, 6, 57, 7, 12)]
    public void AHeatmapBucketAtTheSpringForward_KeepsItsFiveBeforeAndTenAfter(
        int bucketHour, int bucketMinute, int fromHour, int fromMinute, int toHour, int toMinute)
    {
        var (from, to) = ServerTab.GetDrillWindow(At(2026, 3, 8, bucketHour, bucketMinute), 5, 10);

        Assert.Equal(At(2026, 3, 8, fromHour, fromMinute), from);
        Assert.Equal(At(2026, 3, 8, toHour, toMinute), to);
    }

    /// <summary>
    /// A click in the repeated autumn hour opens the sixty real minutes around the instant clicked, in either
    /// occurrence: 05:30 UTC (the first 01:30) opens 05:00 to 06:00 UTC, and 06:30 UTC (the second 01:30) opens
    /// 06:00 to 07:00 UTC.
    /// </summary>
    [Fact]
    public void AClickInTheRepeatedAutumnHour_OpensSixtyRealMinutes()
    {
        /* The point clicked is a UTC instant (#4766), so a click in either occurrence of the repeated hour opens the
           sixty real minutes around it: 05:30 UTC (01:30 EDT) opens 05:00 to 06:00, and 06:30 UTC (01:30 EST) opens
           06:00 to 07:00. The server-local drill used to resolve both to the first occurrence and, for the second,
           opened a window that collapsed to one instant. */
        var (from, to) = ServerTab.GetDrillWindow(At(2026, 11, 1, 5, 30), 30, 30);

        Assert.Equal(At(2026, 11, 1, 5, 0), from);
        Assert.Equal(At(2026, 11, 1, 6, 0), to);

        var (secondFrom, secondTo) = ServerTab.GetDrillWindow(At(2026, 11, 1, 6, 30), 30, 30);

        Assert.Equal(At(2026, 11, 1, 6, 0), secondFrom);
        Assert.Equal(At(2026, 11, 1, 7, 0), secondTo);
        Assert.Equal(TimeSpan.FromMinutes(60), secondTo - secondFrom);
    }





}
