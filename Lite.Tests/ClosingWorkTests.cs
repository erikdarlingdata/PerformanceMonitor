/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows.Threading;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#14088: every way out of Lite waits for the end of the one run of the main window's closing work.</summary>
[InMemoryCredentials]
[Collection("application-theme")]
public sealed class ClosingWorkTests
{
    /// <summary>The window's X first or not, then the exit of the tray and of a takeover, twice.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AnExit_ComesAfterTheEndOfTheClosingWork_AlsoWhenTheWorkRunsAlready(bool windowClosedFirst)
    {
        var (early, exits) = OfflineServerStatusTextTests.Run(w =>
        {
            var lastStep = HoldLastStep(w);
            var count = 0;
            var beforeTheEnd = -1;

            StaTestThread.WithDispatcherContext(() =>
            {
                if (windowClosedFirst)
                {
                    w.Close();
                }

                var first = App.EndAfterClosingWorkAsync(w, () => count++);
                var second = App.EndAfterClosingWorkAsync(w, () => count++);
                beforeTheEnd = count;
                lastStep.SetResult();
                PageLayoutProbe.Pump(Task.WhenAll(first, second));
            });

            return (beforeTheEnd, count);
        });

        Assert.Equal((0, 2), (early, exits));
    }

    [Fact]
    public void AnExit_GoesOn_WhenTheClosingWorkThrows()
    {
        var exits = OfflineServerStatusTextTests.Run(w =>
        {
            HoldLastStep(w).SetException(new IOException("test"));
            var count = 0;
            StaTestThread.WithDispatcherContext(() => PageLayoutProbe.Pump(App.EndAfterClosingWorkAsync(w, () => count++)));
            return count;
        });

        Assert.Equal(1, exits);
    }

    [Fact]
    public void AnUpdate_IsAppliedAfterTheClosingWork_AndAFailedOneStillEndsLite()
    {
        var (early, steps) = OfflineServerStatusTextTests.Run(w =>
        {
            var lastStep = HoldLastStep(w);
            var seen = new List<string>();
            var beforeTheEnd = -1;

            StaTestThread.WithDispatcherContext(() =>
            {
                var restart = App.RestartAfterClosingWorkAsync(
                    w,
                    () =>
                    {
                        seen.Add("apply");
                        throw new IOException("test");
                    },
                    _ => seen.Add("tell"),
                    () => seen.Add("exit"));
                beforeTheEnd = seen.Count;
                lastStep.SetResult();
                PageLayoutProbe.Pump(restart);
            });

            return (beforeTheEnd, seen);
        });

        Assert.Equal(0, early);
        Assert.Equal(["apply", "tell", "exit"], steps);
    }

    /// <summary>#14138: the timers stop after the sweep loop, so a running one shows that the steps behind it were skipped.</summary>
    [Fact]
    public void AStepThatThrows_DoesNotSkipTheStepsAfterIt()
    {
        var stillRunning = OfflineServerStatusTextTests.Run(w =>
        {
            var timer = StartStatusTimer(w);
            HoldLastStep(w).SetException(new IOException("test"));
            StaTestThread.WithDispatcherContext(() => PageLayoutProbe.Pump(w.RunShutdownCleanupAsync()));
            return timer.IsEnabled;
        });

        Assert.False(stillRunning);
    }

    /// <summary>#14138: a sweep loop that never ends, with the window's X first or not. The steps behind it still run within the limit.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TheEndOfAWindowsSession_FinishesTheClosingWorkWithinItsLimit(bool windowClosedFirst)
    {
        var (finished, stillRunning) = OfflineServerStatusTextTests.Run(w =>
        {
            var timer = StartStatusTimer(w);
            HoldLastStep(w);
            var done = false;

            StaTestThread.WithDispatcherContext(() =>
            {
                if (windowClosedFirst)
                {
                    w.Close();
                }

                done = App.FinishClosingWorkForSessionEnd(w, TimeSpan.FromSeconds(1));
            });

            return (done, timer.IsEnabled);
        });

        Assert.True(finished);
        Assert.False(stillRunning);
    }

    private static DispatcherTimer StartStatusTimer(MainWindow window)
    {
        var field = typeof(MainWindow).GetField("_statusTimer", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        var timer = Assert.IsType<DispatcherTimer>(field.GetValue(window));
        timer.Start();
        return timer;
    }

    /// <summary>The closing work of a window whose services never started waits for its sweep loop alone, so the test holds that.</summary>
    private static TaskCompletionSource HoldLastStep(MainWindow window)
    {
        var held = new TaskCompletionSource();
        var field = typeof(MainWindow).GetField("_investigationSweepLoop", BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        field.SetValue(window, held.Task);
        return held;
    }
}
