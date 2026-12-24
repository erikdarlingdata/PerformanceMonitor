/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using PerformanceMonitor.Ui;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5602: the shared STA test thread. Bodies run in order on one thread, an exception keeps its stack, a body that pumps does not
/// let a second one in, the hang guard fires and names the test, and the drain runs the work a body queued before the next body
/// starts. The hang-guard test uses a host of its own: it leaves that host's thread stuck, which the shared one must never be.
/// In the <c>timing</c> collection because it judges 200 to 300 ms limits (the hang guard, a gate that must hold a body out), which a
/// parallel run's load would stretch (#5602).
/// </summary>
[Collection("timing")]
public sealed class StaTestThreadTests
{
    [Fact]
    public void Bodies_RunOneAfterAnother_OnTheSameBackgroundStaThread()
    {
        var first = StaTestThread.Run(Describe);
        var second = StaTestThread.Run(Describe);

        Assert.Equal(first.Id, second.Id);
        Assert.NotEqual(Environment.CurrentManagedThreadId, first.Id);
        Assert.Equal(ApartmentState.STA, first.Apartment);
        Assert.True(first.Background, "the shared thread must be a background thread, or a stuck body keeps the test process alive");
    }

    /// <summary>
    /// #8289: a test window is shown where no monitor shows it, without taking keyboard focus and with no taskbar button, at the size the test
    /// asked for. Judged on the real window handle: Windows itself must find no monitor under it.
    /// </summary>
    [Fact]
    public void ShowOffScreen_PutsTheWindowOnNoMonitor_UnactivatedAndOffTheTaskbar_AtItsOwnSize()
    {
        StaTestThread.Run(() =>
        {
            var window = new Window { Width = 400, Height = 300 };
            try
            {
                StaTestThread.ShowOffScreen(window);
                StaTestThread.WaitForIdle(window.Dispatcher, StaTestThread.IdleLimit);

                var handle = new System.Windows.Interop.WindowInteropHelper(window).Handle;
                Assert.True(window.IsVisible, "the window must still be shown, so WPF lays it out and renders it");
                Assert.Equal(IntPtr.Zero, MonitorFromWindow(handle, MonitorDefaultToNull));
                Assert.False(window.IsActive, "a test window must not take keyboard focus from the developer");
                Assert.False(window.ShowInTaskbar);
                Assert.Equal(400, window.ActualWidth);
                Assert.Equal(300, window.ActualHeight);
            }
            finally
            {
                window.Close();
            }
        });
    }

    private const uint MonitorDefaultToNull = 0;

    [System.Runtime.InteropServices.DllImport("user32.dll")]
    private static extern IntPtr MonitorFromWindow(IntPtr hwnd, uint flags);

    [Fact]
    public void ABodysException_ComesBackToTheCaller_WithItsOwnStack()
    {
        var thrown = Assert.Throws<InvalidOperationException>(() => StaTestThread.Run(() => ThrowFromNamedFrame()));

        Assert.Equal("boom from the body", thrown.Message);
        Assert.Contains(nameof(ThrowFromNamedFrame), thrown.StackTrace);

        /* The thread survives the failure: the next body still runs. */
        Assert.Equal(5, StaTestThread.Run(() => 5));
    }

    [Fact]
    public void ABodyThatPumps_DoesNotLetASecondBodyIn()
    {
        var inside = 0;
        var most = 0;
        var errors = new List<Exception>();
        var callers = Enumerable.Range(0, 3).Select(_ => new Thread(() =>
        {
            try
            {
                for (var i = 0; i < 3; i++)
                {
                    StaTestThread.Run(() =>
                    {
                        var now = Interlocked.Increment(ref inside);
                        InterlockedMax(ref most, now);

                        /* A nested frame: while it runs, anything else queued on this dispatcher would run inside it. */
                        var frame = new DispatcherFrame();
                        var timer = new DispatcherTimer(TimeSpan.FromMilliseconds(15), DispatcherPriority.Normal, (_, _) => frame.Continue = false, Dispatcher.CurrentDispatcher);
                        timer.Start();
                        Dispatcher.PushFrame(frame);
                        timer.Stop();

                        Interlocked.Decrement(ref inside);
                    });
                }
            }
            catch (Exception ex)
            {
                lock (errors)
                {
                    errors.Add(ex);
                }
            }
        })).ToList();

        callers.ForEach(t => t.Start());
        callers.ForEach(t => Assert.True(t.Join(TimeSpan.FromSeconds(60)), "a caller never finished"));

        Assert.Empty(errors);
        Assert.Equal(1, most);
    }

    [Fact]
    public void ABodyThatNeverReturns_FailsItsOwnTest_ByName_AndEveryLaterCallFailsAtOnce()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(300) };
        using var release = new ManualResetEventSlim();
        try
        {
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() => release.Wait()));
            Assert.Contains(nameof(ABodyThatNeverReturns_FailsItsOwnTest_ByName_AndEveryLaterCallFailsAtOnce), timedOut.Message);
            Assert.Contains(nameof(ABodyThatNeverReturns_FailsItsOwnTest_ByName_AndEveryLaterCallFailsAtOnce), host.StuckTest);

            var ran = false;
            var started = Environment.TickCount64;
            var refused = Assert.Throws<InvalidOperationException>(() => host.Run(() => ran = true));
            Assert.Contains(nameof(ABodyThatNeverReturns_FailsItsOwnTest_ByName_AndEveryLaterCallFailsAtOnce), refused.Message);
            Assert.False(ran);
            Assert.True(Environment.TickCount64 - started < 250, "a later call must fail at once, not wait out its own guard");
        }
        finally
        {
            release.Set();
            host.Shutdown();
        }
    }

    /// <summary>
    /// #6632, #7600: a body the guard gave up on may still return later (the two 11-04 hangs returned after 68 s and 126 s), or never.
    /// While it is inside the body a later test is refused at once and told so. Once it has returned and its drain is done the thread
    /// is free, so the next test runs: only the slow body's own test fails, not every WPF test after it in the process. A second
    /// body that then hangs is caught the same way.
    /// </summary>
    [Fact]
    public void AfterTheStrandedBodyReturns_TheNextBodyRuns_AndASecondHangIsStillCaught()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(300) };
        using var release = new ManualResetEventSlim();
        using var releaseSecond = new ManualResetEventSlim();
        using var returned = new ManualResetEventSlim();
        try
        {
            Assert.Throws<TimeoutException>(() => host.Run(() =>
            {
                release.Wait();
                returned.Set();
            }));

            var whileBlocked = Assert.Throws<InvalidOperationException>(() => host.Run(() => { }));
            Assert.Contains("has not returned yet (#6632)", whileBlocked.Message, StringComparison.Ordinal);

            release.Set();
            Assert.True(returned.Wait(TimeSpan.FromSeconds(10)), "the released body did not return");
            /* The job finishes just after the body, when the drain is done; a call in that gap is still refused, so poll. */
            var ran = false;
            Assert.True(SpinWait.SpinUntil(() => RunsAfterRefusals(host, () => ran = true), TimeSpan.FromSeconds(10)),
                "once the stranded body has returned, the next body must run instead of being refused for the rest of the process");
            Assert.True(ran);
            Assert.Null(host.StuckTest);

            Assert.Throws<TimeoutException>(() => host.Run(() => releaseSecond.Wait()));
            Assert.Contains("has not returned yet (#6632)", Assert.Throws<InvalidOperationException>(() => host.Run(() => { })).Message, StringComparison.Ordinal);
        }
        finally
        {
            release.Set();
            releaseSecond.Set();
            host.Shutdown();
        }
    }

    /// <summary>Tries one body: true when it ran, false when the host refused it because the stranded body was still inside.</summary>
    private static bool RunsAfterRefusals(StaHost host, Action body)
    {
        try
        {
            host.Run(body);
            return true;
        }
        catch (InvalidOperationException)
        {
            return false;
        }
    }

    /// <summary>#6216: a stuck body leaves no stack to read, so the guard's message names the last step the body reached and what the thread and dispatcher were doing.</summary>
    [Fact]
    public void TheHangGuardsMessage_NamesTheLastStep_AndSaysABlockedBodyWasWaitingWithNothingToRun()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(300) };
        using var release = new ManualResetEventSlim();
        try
        {
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() =>
            {
                host.Step("tab 3, waiting for the release");
                release.Wait();
            }));

            Assert.Contains("tab 3, waiting for the release", timedOut.Message);
            Assert.Contains("it is waiting, and the dispatcher has nothing to run", timedOut.Message);
        }
        finally
        {
            release.Set();
            host.Shutdown();
        }
    }

    /// <summary>
    /// #7600: two CI hangs showed a body waiting with no CPU and nothing on the dispatcher, and the step names could not say what it waited on
    /// (the bodies returned after 126 s and 68 s). The message now carries the runtime's state for the thread, its native stack (the leaf names
    /// the wait call) and the process counters around it, so the next hang names its wait.
    /// </summary>
    [Fact]
    public void TheHangGuardsMessage_NamesTheNativeWaitCall_TheRuntimeState_AndTheProcessCounters()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(300) };
        using var release = new ManualResetEventSlim();
        try
        {
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() =>
            {
                host.Step("waiting on an event");
                release.Wait();
            }));

            Assert.Contains("The runtime's state for the thread is", timedOut.Message);
            Assert.Contains("WaitSleepJoin", timedOut.Message);
            /* A sub-second guard reads in ms: "within 0 s" named nothing. */
            Assert.Contains("did not return within 300 ms:", timedOut.Message);

            /* A frame of the stack is a wait call, in whatever module holds it: an STA thread's wait pumps messages, so the leaf can be
               ntdll!NtWaitFor... on one machine and win32u!NtUserMsgWaitFor... on another. The whole message is the failure text: xunit cuts a long value. */
            Assert.True(
                Regex.IsMatch(timedOut.Message, @"Its native stack, leaf first, was [^\r\n]*?[\w.]+!\w*Wait\w*\+0x"),
                timedOut.Message);
            Assert.Contains("file reads", timedOut.Message);
            Assert.Contains("page faults", timedOut.Message);
            Assert.Contains("MB of memory free", timedOut.Message);
        }
        finally
        {
            release.Set();
            host.Shutdown();
        }
    }

    /// <summary>
    /// #7600: the three stalls of 11-06 all had the shared thread parked in <c>wpfgfx_cor3!MilComposition_SyncFlush</c>, the UI thread waiting
    /// for WPF's render thread, in bodies that were one TextBlock or one small window, each early in a fresh test process. The message says
    /// whether WPF's render engine was already loaded when the body began (the body that loads it pays the engine's start-up) and reads the
    /// render thread's own stack, so the next stall names what that thread waited on.
    /// </summary>
    [Fact]
    public void TheHangGuardsMessage_SaysWhetherTheRenderEngineWasLoaded_AndNamesTheRenderThreadsWait()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(300) };
        using var release = new ManualResetEventSlim();
        try
        {
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() =>
            {
                /* Showing a window starts WPF's render engine and its render thread when nothing in the process has yet. */
                var window = new Window { Width = 50, Height = 50, ShowInTaskbar = false };
                StaTestThread.ShowOffScreen(window);
                host.Step("waiting with a window shown");
                release.Wait();
                window.Close();
            }));

            Assert.True(
                Regex.IsMatch(timedOut.Message, @"WPF's render engine \(wpfgfx\w*\) was (already|not yet) loaded when the body began"),
                timedOut.Message);
            /* The render thread is found by the wpfgfx frames on its stack, so a sentence that names one carries such a frame. Whether one is found
               depends on where that thread was at the sample's instant and on how far its stack could be unwound, so a sample that found none says
               so instead, and either sentence is the probe's answer. */
            Assert.True(
                Regex.IsMatch(timedOut.Message, @"WPF's render thread \(native id \d+, .*?\) was at: [^\r\n]*?wpfgfx")
                || timedOut.Message.Contains("No other thread in the process had a wpfgfx frame on its stack at the sample", StringComparison.Ordinal),
                timedOut.Message);
        }
        finally
        {
            release.Set();
            host.Shutdown();
        }
    }

    /// <summary>
    /// #7600: in every leg's result file the first WPF body of the process pays WPF's render engine start-up (5 to 12 s on a green leg, 61 to
    /// 126 s on the five stalled ones), and every later WPF test is fast. That cost landed inside whichever test's hang guard came first. The
    /// host starts the engine once per process, on the shared thread before its first body, bounded by a start-up guard of its own and by no
    /// test's hang guard: a start-up that overruns it is named as the start-up, not as the test, and bodies run once it has finished, each
    /// beginning with the engine loaded.
    /// </summary>
    [Fact]
    public void TheRenderEngineIsStartedBeforeTheFirstBody_AndAStartUpThatOverrunsTheGuard_IsNamedAsItself()
    {
        /* The start-up is held until this test releases it, so it overruns the 1 ms guard whatever the engine costs here: in a process where an
           earlier host has loaded the engine, the window shows and closes in 0 ms, inside even a 1 ms guard. The first call then names the start-up,
           not this body, whose own hang guard stays at its default. */
        using var hold = new ManualResetEventSlim();
        var host = new StaHost { StartUpGuard = TimeSpan.FromMilliseconds(1), StartUpHold = hold };
        try
        {
            var ran = false;
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() => ran = true));
            Assert.False(ran);
            Assert.StartsWith("WPF's render engine did not start within 1 ms", timedOut.Message);
            Assert.Contains("render engine start-up", host.StuckTest);

            /* Released, the start-up returns, the host runs bodies again, and each begins with the engine already loaded. */
            hold.Set();
            var loadedAtBodyStart = false;
            Assert.True(
                SpinWait.SpinUntil(() => RunsAfterRefusals(host, () => loadedAtBodyStart = RenderEngineIsLoaded()), TimeSpan.FromSeconds(60)),
                "once the engine's start-up has finished, the next body must run instead of being refused");
            Assert.True(loadedAtBodyStart, "the first body ran before WPF's render engine was loaded");
        }
        finally
        {
            hold.Set();
            host.Shutdown();
        }
    }

    /// <summary>
    /// #7600: the start-up runs on the host's thread before its first body, and a test that shortens the hang guard shortens only what a body may
    /// take. A fresh host with a 1 ms hang guard, which no start-up can meet, must still fail inside its body, naming this test and not the start-up.
    /// </summary>
    [Fact]
    public void TheRenderEngineStartUp_IsNotChargedToTheBodysHangGuard_SoAShortGuardFailsInTheBody()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(1) };
        using var release = new ManualResetEventSlim();
        try
        {
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() => release.Wait()));

            Assert.StartsWith("WPF test body did not return within 1 ms", timedOut.Message);
            Assert.Contains(nameof(TheRenderEngineStartUp_IsNotChargedToTheBodysHangGuard_SoAShortGuardFailsInTheBody), timedOut.Message);
            Assert.Contains(nameof(TheRenderEngineStartUp_IsNotChargedToTheBodysHangGuard_SoAShortGuardFailsInTheBody), host.StuckTest);
        }
        finally
        {
            release.Set();
            host.Shutdown();
        }
    }

    [Fact]
    public void TheHangGuardsMessage_SaysABodyThatSpinsInOneCall_WasUsingTheCpu()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(300) };
        using var release = new ManualResetEventSlim();
        try
        {
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() =>
            {
                host.Step("spinning");
                while (!release.IsSet)
                {
                    Thread.SpinWait(100);
                }
            }));

            Assert.Contains("\"spinning\"", timedOut.Message);
            Assert.Contains("it is spinning inside one call", timedOut.Message);
        }
        finally
        {
            release.Set();
            host.Shutdown();
        }
    }

    [System.Runtime.InteropServices.DllImport("kernel32.dll")]
    private static extern uint GetCurrentThreadId();

    /// <summary>
    /// The probe holds the thread it reads suspended for a moment. A garbage collection that starts in that moment waits for the thread when it is
    /// running managed code, and the runtime stops the reading thread too, before it can let the other one go. The whole process then stood still
    /// until its CI leg ran out of time. A failure here is a run that never ends.
    /// </summary>
    [Fact]
    public void ReadingAThreadThatRunsManagedCode_WhileCollectionsRun_ComesBackEveryTime()
    {
        var stop = false;
        var spinnerId = 0;
        var spinner = new Thread(() =>
        {
            Volatile.Write(ref spinnerId, (int)GetCurrentThreadId());
            while (!Volatile.Read(ref stop))
            {
                Thread.SpinWait(100);
            }
        }) { IsBackground = true };
        var collector = new Thread(() =>
        {
            while (!Volatile.Read(ref stop))
            {
                GC.Collect(0);
            }
        }) { IsBackground = true };
        spinner.Start();
        collector.Start();
        try
        {
            Assert.True(SpinWait.SpinUntil(() => Volatile.Read(ref spinnerId) != 0, TimeSpan.FromSeconds(30)), "the spinning thread did not start");
            var read = 0;
            var watch = System.Diagnostics.Stopwatch.StartNew();
            while (watch.Elapsed < TimeSpan.FromSeconds(3) || (read == 0 && watch.Elapsed < TimeSpan.FromSeconds(60)))
            {
                read += StaThreadProbe.CaptureFrames((uint)Volatile.Read(ref spinnerId), out _).Count > 0 ? 1 : 0;
            }

            Assert.True(read > 0, "no read of the spinning thread's stack succeeded");
        }
        finally
        {
            Volatile.Write(ref stop, true);
            spinner.Join(TimeSpan.FromSeconds(30));
            collector.Join(TimeSpan.FromSeconds(30));
        }
    }

    [Fact]
    public void TheHangGuardsMessage_SaysABodyWhoseDispatcherNeverRunsOut_IsStillRunningWork()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromMilliseconds(300) };
        using var release = new ManualResetEventSlim();
        try
        {
            var timedOut = Assert.Throws<TimeoutException>(() => host.Run(() =>
            {
                host.Step("pumping");
                var dispatcher = Dispatcher.CurrentDispatcher;
                var frame = new DispatcherFrame();
                Action again = null!;
                /* The shape of a layout that never settles: each operation queues the next, so the idle priority is never reached. */
                again = () =>
                {
                    if (release.IsSet)
                    {
                        frame.Continue = false;
                        return;
                    }

                    dispatcher.BeginInvoke(DispatcherPriority.Render, again);
                };
                again();
                Dispatcher.PushFrame(frame);
            }));

            Assert.Contains("\"pumping\"", timedOut.Message);
            Assert.Contains("it is still running dispatcher work that does not end", timedOut.Message);
        }
        finally
        {
            release.Set();
            host.Shutdown();
        }
    }

    /// <summary>#6216: the wait for idle that every layout probe makes is bounded, so a dispatcher that never reaches idle fails that one test and leaves the shared thread usable.</summary>
    [Fact]
    public void ASettleWhoseDispatcherNeverReachesIdle_FailsAtItsLimit_AndTheSharedThreadStaysUsable()
    {
        var stop = false;
        var thrown = Assert.Throws<TimeoutException>(() => StaTestThread.Run(() =>
        {
            var window = new Window { Width = 50, Height = 50, ShowInTaskbar = false };
            var dispatcher = Dispatcher.CurrentDispatcher;
            Action again = null!;
            again = () =>
            {
                if (!stop)
                {
                    dispatcher.BeginInvoke(DispatcherPriority.Render, again);
                }
            };
            again();
            try
            {
                ClippedTextProbe.Settle(window, TimeSpan.FromMilliseconds(300));
            }
            finally
            {
                /* The body's drain waits for idle too, so the churn this test makes stops before the body returns. */
                stop = true;
            }
        }));

        Assert.Contains("did not reach application idle within 300 ms", thrown.Message);
        Assert.Matches(@"it ran [1-9]\d* operations meanwhile", thrown.Message);
        Assert.Equal(9, StaTestThread.Run(() => 9));
    }

    /// <summary>
    /// #7968: a CI body spent 34 s building and showing a window, then began a 30 s wait for idle. The wait's limit passed after the hang guard (60 s then, 180 s now)
    /// did, so the guard stranded the shared thread instead of the wait failing its own test. The wait is now cut to what the guard has left.
    /// </summary>
    [Fact]
    public void AWaitForIdleThatBeginsLateInTheGuardsBudget_IsCutToWhatTheGuardHasLeft_AndTheThreadIsFreed()
    {
        var host = new StaHost { HangGuard = TimeSpan.FromSeconds(4) };
        var stop = false;
        try
        {
            var thrown = Assert.Throws<TimeoutException>(() => host.Run(() =>
            {
                host.Step("slow work before the wait");
                TestWait.Elapse(TimeSpan.FromSeconds(1));
                var dispatcher = Dispatcher.CurrentDispatcher;
                Action again = null!;
                /* A dispatcher that never reaches idle: each operation queues the next one ahead of it. */
                again = () =>
                {
                    if (!stop)
                    {
                        dispatcher.BeginInvoke(DispatcherPriority.Render, again);
                    }
                };
                again();
                try
                {
                    /* The 30 s a Settle asks for, with 3 s of the 4 s guard left. */
                    StaTestThread.WaitForIdle(dispatcher, StaTestThread.IdleLimit);
                }
                finally
                {
                    stop = true;
                }
            }));

            Assert.Contains("did not reach application idle within", thrown.Message);
            Assert.Contains("cut from 30000 ms", thrown.Message);
            Assert.DoesNotContain("WPF test body did not return", thrown.Message);

            /* The wait failed inside the body, so the guard never stranded the thread: the next body runs, it is not refused. */
            Assert.Equal(9, host.Run(() => 9));
        }
        finally
        {
            stop = true;
            host.Shutdown();
        }
    }

    [Fact]
    public void AfterABody_TheDispatcherIsDrained_AndAWindowItLeftOpenIsClosed()
    {
        var queuedRan = false;
        Window? left = null;
        StaTestThread.Run(() =>
        {
            Dispatcher.CurrentDispatcher.BeginInvoke(DispatcherPriority.ApplicationIdle, new Action(() => queuedRan = true));
            left = new Window { Width = 50, Height = 50, ShowInTaskbar = false };
            StaTestThread.ShowOffScreen(left);
        });

        Assert.True(queuedRan, "work the body queued must run before the next test, not during it");
        Assert.False(StaTestThread.Run(() => left!.IsVisible), "a window the body left open must be closed by the drain");
    }

    /* #10145: the guard fails a body that ends with more watchers than it began with. #10148 stopped a cell sized with no window from taking a watcher,
       so no product path leaves one for the fact to use: the first half gives the host a reader it moves by hand. The second half is the real count: a
       cell in a shown window loads and takes its watcher, and closing the window unloads it. A host of its own, so the thread ends with the test. */
    [Fact]
    public void ABodyThatLeavesWatchersOnTheThread_FailsItsOwnTest_NamingTheCount_AndOneThatUnloadsThemPasses()
    {
        var fake = 5;
        var leaking = new StaHost { WatcherCount = () => fake };
        var host = new StaHost();
        try
        {
            var leak = Assert.Throws<InvalidOperationException>(() => leaking.Run(() => { fake += 3; }));
            Assert.Contains("left 3 ", leak.Message, StringComparison.Ordinal);

            var before = host.Run(() => AccessibleNames.WatcherCount);
            host.Run(() =>
            {
                var cell = new DataGridCell();
                var window = new Window { Content = cell, Width = 100, Height = 100, ShowInTaskbar = false };
                try
                {
                    StaTestThread.Settle(window);
                    AccessibleNames.OnCellSized(cell, new RoutedEventArgs(FrameworkElement.SizeChangedEvent));
                    Assert.Equal(before + 1, AccessibleNames.WatcherCount);
                }
                finally
                {
                    window.Close();
                }

                StaTestThread.WaitForIdle(Dispatcher.CurrentDispatcher, StaTestThread.IdleLimit);
            });

            Assert.Equal(before, host.Run(() => AccessibleNames.WatcherCount));
        }
        finally
        {
            leaking.Shutdown();
            host.Shutdown();
        }
    }

    [Fact]
    public void AClassOnTheWatcherAllowList_MayLeaveWatchers_AndEveryEntryGivesAReason()
    {
        Assert.Throws<InvalidOperationException>(() => StaWatcherGuard.Judge(2, 3, "Some.Class"));
        StaWatcherGuard.Judge(3, 3, "Some.Class");
        StaWatcherGuard.Judge(3, 1, "Some.Class");

        var allowed = new Dictionary<string, string> { ["Some.Class"] = "a reason of some length, for the test" };
        StaWatcherGuard.Judge(2, 9, "Some.Class", allowed);
        Assert.Throws<InvalidOperationException>(() => StaWatcherGuard.Judge(2, 9, "Other.Class", allowed));

        Assert.All(StaWatcherGuard.Allowed, entry => Assert.True(entry.Value.Length >= 20, entry.Key + " is on the watcher allow list without a reason"));
    }

    [Fact]
    public void AnAsyncBody_ResumesOnTheSharedThread_AfterEachAwait()
    {
        var ids = new List<int>();
        StaTestThread.Run(async () =>
        {
            ids.Add(Environment.CurrentManagedThreadId);
            await Task.Delay(10);
            ids.Add(Environment.CurrentManagedThreadId);
            await Dispatcher.Yield(DispatcherPriority.Background);
            ids.Add(Environment.CurrentManagedThreadId);
        });

        Assert.Single(ids.Distinct());
        Assert.NotEqual(Environment.CurrentManagedThreadId, ids[0]);
    }

    [Fact]
    public void ExceptionFromWorkTheBodyQueued_ComesBackToTheTest_AndDoesNotEndTheThread()
    {
        var thrown = Assert.Throws<AggregateException>(() => StaTestThread.Run(() =>
            Dispatcher.CurrentDispatcher.BeginInvoke(DispatcherPriority.Background, new Action(() => throw new FormatException("queued work failed")))));

        Assert.Contains(thrown.InnerExceptions, e => e is FormatException { Message: "queued work failed" });
        Assert.Equal(7, StaTestThread.Run(() => 7));
    }

    /// <summary>#13013: a failed assertion does not hide what the queued work threw, which is often why it failed.</summary>
    [Fact]
    public void ABodyThatFailsAfterItsQueuedWorkThrew_ReportsBoth_TheBodysOwnFailureFirst()
    {
        var thrown = Assert.Throws<AggregateException>(() => StaTestThread.Run(() =>
        {
            var dispatcher = Dispatcher.CurrentDispatcher;
            dispatcher.BeginInvoke(DispatcherPriority.Background, new Action(() => throw new FormatException("queued work failed")));
            StaTestThread.WaitForIdle(dispatcher, TimeSpan.FromSeconds(10));
            ThrowFromNamedFrame();
        }));

        Assert.Equal(new[] { "boom from the body", "queued work failed" }, thrown.InnerExceptions.Select(e => e.Message));
        Assert.Contains(nameof(ThrowFromNamedFrame), thrown.InnerExceptions[0].StackTrace);
    }

    [Fact]
    public async Task EnterExclusive_KeepsABodyOut_UntilItIsDisposed()
    {
        var ran = new ManualResetEventSlim();
        Task caller;
        using (StaTestThread.EnterExclusive())
        {
            caller = Task.Run(() => StaTestThread.Run(() => ran.Set()));
            Assert.False(ran.Wait(TimeSpan.FromMilliseconds(200)), "a body ran while a thread that owns its own thread held the gate");
        }

        await caller.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.True(ran.IsSet);
    }

    /// <summary>Whether WPF's native render engine is in the process. It loads with the first MediaContext, so this is what a started engine looks like from outside the harness.</summary>
    private static bool RenderEngineIsLoaded()
    {
        using var process = System.Diagnostics.Process.GetCurrentProcess();
        return process.Modules.Cast<System.Diagnostics.ProcessModule>().Any(m => m.ModuleName.StartsWith("wpfgfx", StringComparison.OrdinalIgnoreCase));
    }

    private static (int Id, ApartmentState Apartment, bool Background) Describe() =>
        (Environment.CurrentManagedThreadId, Thread.CurrentThread.GetApartmentState(), Thread.CurrentThread.IsBackground);

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void ThrowFromNamedFrame() => throw new InvalidOperationException("boom from the body");

    private static void InterlockedMax(ref int target, int value)
    {
        int seen;
        while ((seen = Volatile.Read(ref target)) < value && Interlocked.CompareExchange(ref target, value, seen) != seen)
        {
        }
    }
}
