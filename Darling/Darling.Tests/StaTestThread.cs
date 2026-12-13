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
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Threading;
using PerformanceMonitor.Ui;
using Xunit;

/// <summary>
/// #5602: every test that needs WPF runs its body on ONE shared STA thread per test process, instead of starting a thread of its
/// own. WPF keeps process-wide state that is not thread-safe (#5559: the <c>DependencyPropertyDescriptor</c> cache and its
/// unsynchronised <c>AddValueChanged</c> dictionary) and per-thread state that is expensive to leave behind (#5596: a weak-event
/// table and a dispatcher per thread, 300 ms each at process exit). Fifty test files each starting their own thread meant both.
/// <para>
/// <b>One body at a time, end to end.</b> A body that pumps (<c>Dispatcher.PushFrame</c>, a modal loop) lets a second queued
/// <c>Invoke</c> run inside it, which is #5559 again. So the CALLER takes a process-wide gate before it queues its body and
/// releases it after the body and its drain have returned; the dispatcher never has two bodies queued. The wait for the gate is
/// not charged to the hang guard.
/// </para>
/// <para>
/// <b>Drain.</b> After each body the thread closes any window the body left open and runs the dispatcher to application-idle,
/// so work one test queued does not run during the next. An exception thrown by queued work (a timer tick, a Loaded handler)
/// does not end the thread and the process: it is handed to the test whose body or drain ran it.
/// </para>
/// <para>
/// <b>Hang guard.</b> A body that does not return within <see cref="HangGuard"/> fails the calling test, naming it. The shared
/// thread is then stuck inside that body and cannot be freed, so every later WPF test that asks while the body is still inside
/// it fails at once with a message naming the stuck test, instead of each waiting out its own 180 s. A body that does return
/// (it was slow, not blocked for good: #6632, and the five stalls seen under #7600 all returned within 126 s, so the guard is 180 s and not 60 s) frees the thread
/// again once its drain is done, and the tests after that run; only the slow body's own test fails (#7600).
/// </para>
/// <para>
/// <b>Render engine start-up (#7600).</b> The first WPF body of a process pays WPF's render engine start-up (5 to 12 s on a green CI leg, 61 to
/// 126 s on the stalled ones, the thread waiting in <c>wpfgfx_cor3!MilComposition_SyncFlush</c> for the render thread), and every later WPF test
/// is fast. So the thread shows and closes one window before its first body, under a guard of its own (<see cref="StaHost.StartUpGuard"/>) and
/// never under a test's hang guard, so a host whose test shortens <see cref="HangGuard"/> to 300 ms still measures only its body: a start-up that
/// overruns its guard is named as the start-up, not as whichever test came first, and later tests are refused until it returns. Its duration goes
/// to the leg's log.
/// </para>
/// <para>
/// <b>The Application (#8433).</b> The same start-up creates the process's one <see cref="Application"/>, on this thread, before the first body,
/// and <see cref="ApplicationThemeGuard"/> watches its merged dictionaries from then on. A body's <c>Application.Current ?? new Application { ... }</c>
/// therefore always finds it, and a theme dictionary any body merges, even one it removes again before returning, is recorded against that body's
/// test. A first body that created the <see cref="Application"/> itself would merge before the collection could be watched, and a merge it removed
/// again before returning would leave nothing to see.
/// </para>
/// <para>
/// <b>Where it stuck (#6216).</b> .NET Core cannot capture another thread's stack, so the timeout message carries what can be read from
/// outside: the last step the body named with <see cref="Step"/>, how many dispatcher operations ran (a loop that never settles starts
/// them without end; one that never finishes leaves one running; a pump waiting on a frame starts none), and the thread's state and CPU
/// over a quarter-second sample.
/// </para>
/// <para>
/// Tests that must own a thread (a dispatcher shutdown, a thread that has to END while the test looks at the process) stay on
/// their own thread and take <see cref="EnterExclusive"/> around it, so they cannot overlap a body running here. The allow list
/// is in <c>StaThreadCensusTests</c>, with a reason per file.
/// </para>
/// This file lives in Darling.Tests and is compiled into Lite.Tests by a link (one host, two suites). It is in the global
/// namespace so the Lite classes, which sit in a different namespace, need no extra <c>using</c>.
/// </summary>
internal static class StaTestThread
{
    private static readonly StaHost s_host = new() { CreatesApplication = true };
    internal static volatile string? BodyTest;
    static StaTestThread()
    {
        PerformanceMonitor.Darling.Viewer.ViewerTimeHelper.StrayProbe = what =>
        {
            if (Thread.CurrentThread.Name != "StaTestThread") { return; }
            var origin = TestContext.Current.Test?.TestDisplayName ?? "?";
            var body = BodyTest;
            if (body is not null && body == origin) { return; }
            var frames = new System.Diagnostics.StackTrace(false).GetFrames().Select(f => f.GetMethod()).Where(m => m is not null).Select(m => m!.DeclaringType?.Name + "." + m.Name).Take(9);
            System.IO.File.AppendAllText(System.IO.Path.Combine(System.IO.Path.GetTempPath(), "stray-statics.log"), $"STRAY {what} origin=[{origin}] body=[{body}] {string.Join(" | ", frames)}{Environment.NewLine}");
        };
    }

    /// <summary>How long a body (and its drain) may take before the calling test fails. Settable so a test can shorten it.</summary>
    internal static TimeSpan HangGuard { get => s_host.HangGuard; set => s_host.HangGuard = value; }

    /// <summary>Runs <paramref name="body"/> on the shared STA thread and returns when it and its drain are done. Its exception comes back here with its own stack.</summary>
    internal static void Run(Action body) => s_host.Run(body);

    /// <summary>Runs <paramref name="body"/> on the shared STA thread and returns its result.</summary>
    internal static T Run<T>(Func<T> body) => s_host.Run(body);

    /// <summary>Runs an async <paramref name="body"/> on the shared STA thread: its continuations come back to that thread's dispatcher.</summary>
    internal static void Run(Func<Task> body) => s_host.Run(body);

    /// <summary>
    /// #8273: runs <paramref name="body"/> on the shared STA thread with the dispatcher's own <see cref="SynchronizationContext"/> installed, as a
    /// handler the app's UI thread runs has it. A synchronous body runs with no context (<see cref="StaHost"/>: a wait it makes on a task must not
    /// deadlock the thread), so a tab selection it makes fires an <c>async void</c> <c>SelectionChanged</c> handler whose code after its first await
    /// resumes on the thread pool and touches the control from the wrong thread; the exception escapes the handler and is printed as an unhandled
    /// thread error that fails no test. Under this, that continuation is posted to the dispatcher and runs on this thread in the body's next pump
    /// (<see cref="WaitForIdle(Dispatcher, TimeSpan)"/>, <see cref="Settle"/>) or the host's drain. The body must not wait on a task: a continuation
    /// posted to this thread cannot run while it waits.
    /// </summary>
    internal static void WithDispatcherContext(Action body)
    {
        var dispatcher = Dispatcher.FromThread(Thread.CurrentThread)
            ?? throw new InvalidOperationException("WithDispatcherContext runs inside a StaTestThread.Run body: this thread has no dispatcher.");
        var prior = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(new DispatcherSynchronizationContext(dispatcher));
        try
        {
            body();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(prior);
        }
    }

    /// <summary>
    /// Selects every tab between <paramref name="element"/> and the root, innermost first, as a click on each would, so the element is laid out
    /// and visible. The selections run under <see cref="WithDispatcherContext"/>, so the handlers they fire resume on the tab's thread (#8273).
    /// </summary>
    internal static void Reveal(DependencyObject element) => WithDispatcherContext(() =>
    {
        for (var at = element; at is not null; at = LogicalTreeHelper.GetParent(at))
        {
            if (at is TabItem item && ItemsControl.ItemsControlFromItemContainer(item) is TabControl owner)
            {
                owner.SelectedItem = item;
            }
        }
    });

    /// <summary>
    /// #6216: names the step the running body has reached ("tab 3, Alert rules"). Costs one field write. When the hang guard fires, its
    /// message says which step the stuck body last named and how long ago, because a thread stuck in a native call has no stack to read.
    /// </summary>
    internal static void Step(string what) => s_host.Step(what);

    /// <summary>
    /// How long <see cref="Settle"/> waits for application idle at most. A sixth of the 180 s hang guard, so a settle that never ends fails its own test well before the guard
    /// strands the shared thread. #7968: the wait is also cut to what the body's hang guard has left (<see cref="StaHost.WithinGuard"/>), because a body that
    /// spent 34 s before it began waiting (a window's first composition flush on a loaded runner) could not otherwise reach this limit before the guard.
    /// </summary>
    internal static readonly TimeSpan IdleLimit = TimeSpan.FromSeconds(30);

    /// <summary>
    /// #6333: shows the window and lets the dispatcher reach application idle, with the wait bounded. Replaces the unbounded
    /// <c>PushFrame</c> each WPF test class copied: a frame that is never woken left the body, and with it the shared thread, waiting
    /// until the hang guard (60 s then, 180 s now) stranded every later WPF test in the process (a Lite shard lost a whole class that way).
    /// A window that is not showing yet is shown with <see cref="ShowOffScreen"/>; one the test already showed is left where the test put it (#8289).
    /// </summary>
    internal static void Settle(Window window)
    {
        Step("Settle: showing the window off-screen unless it is showing already");
        if (!window.IsVisible)
        {
            ShowOffScreen(window);
        }

        WaitForIdle(window.Dispatcher, IdleLimit);
    }

    /// <summary>
    /// #10145: for a body that sized content with <c>Measure</c> and <c>Arrange</c> and never showed it, so nothing in it ever loads or unloads and the accessible-name
    /// text watchers <see cref="AccessibleNames"/> put on its tabs, rows and cells stay on the thread. Raises <c>Unloaded</c> on every element under <paramref name="root"/>
    /// (visual and logical trees), as closing a shown window would, once the body's checks are made.
    /// </summary>
    internal static void UnloadTree(DependencyObject root)
    {
        var seen = new HashSet<DependencyObject>();
        var pending = new Stack<DependencyObject>();
        pending.Push(root);
        while (pending.Count > 0)
        {
            var node = pending.Pop();
            if (!seen.Add(node))
            {
                continue;
            }

            if (node is FrameworkElement element)
            {
                element.RaiseEvent(new RoutedEventArgs(FrameworkElement.UnloadedEvent));
            }

            if (node is System.Windows.Media.Visual or System.Windows.Media.Media3D.Visual3D)
            {
                for (var i = 0; i < System.Windows.Media.VisualTreeHelper.GetChildrenCount(node); i++)
                {
                    pending.Push(System.Windows.Media.VisualTreeHelper.GetChild(node, i));
                }
            }

            foreach (var child in LogicalTreeHelper.GetChildren(node))
            {
                if (child is DependencyObject dependencyChild)
                {
                    pending.Push(dependencyChild);
                }
            }
        }
    }

    /// <summary>
    /// #8289: how a test shows a window. A test window exists so WPF lays out and renders its content; no person looks at it. Shown with WPF's
    /// defaults, each one landed on the developer's screen at the default cascade position with a taskbar button and took keyboard focus: a run of
    /// the 89 WPF classes of Darling.Tests put 143 windows on screen (median 76 ms each) and took the foreground 144 times, so typing in the editor
    /// during a local run was interrupted about 150 times. Here the window is placed past the right edge of the virtual screen (see
    /// <see cref="PlaceOffScreen"/>), is not activated and gets no taskbar button. Width and Height stay the test's own, so a test that measures at a
    /// real window size (#7478) measures the same; the test executables carry no DPI manifest, so the window's DPI does not follow its position.
    /// <para>A <c>Popup</c> (a menu, a drop-down, a tooltip) is still moved onto a monitor by WPF, so it can flash, but it never takes focus. A test
    /// that checks where a popup opens next to its window needs the window on a monitor: <see cref="ShowOnAMonitor"/>.</para>
    /// <para><c>Window.Show()</c> is banned in both test projects (BannedSymbols.txt), so a new test cannot bring the windows back.</para>
    /// </summary>
    internal static void ShowOffScreen(Window window)
    {
        PlaceOffScreen(window);
        ShowUnactivated(window);
    }

    /// <summary>
    /// #8289: places a window past the right edge of the virtual screen, so off every monitor whatever its width (a fixed <c>Left = -4000</c> still
    /// lands on a monitor to the left of the primary), with no taskbar button, without showing it. For a window the code under test shows itself
    /// (a dialog's <c>ShowDialog()</c>): set its Owner and place it here first. A dialog centred on its owner is moved back onto the monitor by WPF.
    /// </summary>
    internal static void PlaceOffScreen(Window window)
    {
        window.ShowInTaskbar = false;
        window.WindowStartupLocation = WindowStartupLocation.Manual;
        window.Left = SystemParameters.VirtualScreenLeft + SystemParameters.VirtualScreenWidth + 100;
        window.Top = SystemParameters.VirtualScreenTop;
    }

    /// <summary>
    /// #8289: shows a window where the test placed it, on a monitor, without activating it and with no taskbar button. Only for a test that checks
    /// where a popup opens beside its window: WPF moves a popup onto a monitor, so beside an off-screen window it cannot open where it would for a
    /// person (the sidebar More menu opened left of its button, not right of it). The window flashes on the screen but never takes keyboard focus.
    /// </summary>
    internal static void ShowOnAMonitor(Window window)
    {
        window.ShowInTaskbar = false;
        ShowUnactivated(window);
    }

    /// <summary>
    /// #10515: shows a window off screen (<see cref="ShowOffScreen"/>) and lays its content out at the content area a window of
    /// <paramref name="outer"/> gets, whatever the desktop is. Windows clamps a shown window to the desktop, so on a desktop smaller than
    /// <paramref name="outer"/> the shown window and everything in it come up smaller than the test asked for (an 800x600 desktop gives a
    /// 980 px wide window 820 px). The frame is the window's non-client size: its window rectangle less its client rectangle, read from its
    /// handle after the show and a first layout pass and converted to device-independent units. That is the size the window's own measure
    /// and arrange take off its outer size. It stays the same when the window is clamped, and no content can change it. The content is
    /// given <paramref name="outer"/> less that frame, less its own margin. On a desktop that holds <paramref name="outer"/> that is the size
    /// the content gets anyway. Returns the frame, for <see cref="LayOutAt"/>, and the content area. A frame below zero, or not smaller than
    /// <paramref name="outer"/>, fails the test with a message naming the window type.
    /// </summary>
    internal static (Size Frame, Size Area) ShowAt(Window window, Size outer)
    {
        window.Width = outer.Width;
        window.Height = outer.Height;
        ShowOffScreen(window);
        LayOutPass(window);
        var read = NonClientFrame(window);
        Assert.True(
            read.X >= 0 && read.X < outer.Width && read.Y >= 0 && read.Y < outer.Height,
            $"ShowAt: the {window.GetType().Name} window's frame, read from its handle, is {read.X:0.##} x {read.Y:0.##}. "
            + $"A frame is zero or more and smaller than the outer size, {outer.Width:0.##} x {outer.Height:0.##}, in each dimension (#10515).");
        var frame = new Size(read.X, read.Y);
        return (frame, LayOutAt(window, outer, frame));
    }

    /// <summary>
    /// #10515: resizes a window shown with <see cref="ShowAt"/> to <paramref name="outer"/> and gives its content the content area that size
    /// leaves inside <paramref name="frame"/> (the frame <see cref="ShowAt"/> read from the window's handle), less the content's own margin,
    /// then lets it settle. The frame is not read again: a window's non-client size does not depend on its outer size. Returns the content
    /// area. A window whose content is not a <see cref="FrameworkElement"/> fails the test with a message naming the window type.
    /// </summary>
    internal static Size LayOutAt(Window window, Size outer, Size frame)
    {
        window.Width = outer.Width;
        window.Height = outer.Height;
        var area = new Size(outer.Width - frame.Width, outer.Height - frame.Height);
        var root = window.Content as FrameworkElement
            ?? throw new InvalidOperationException(
                $"LayOutAt: the {window.GetType().Name} window's content is {(window.Content is null ? "null" : $"a {window.Content.GetType().Name}")}, "
                + "not a FrameworkElement, so it cannot be given the content area (#10515).");
        root.Width = Math.Max(0, area.Width - root.Margin.Left - root.Margin.Right);
        root.Height = Math.Max(0, area.Height - root.Margin.Top - root.Margin.Bottom);
        LayOutPass(window);
        return area;
    }

    private static void LayOutPass(Window window)
    {
        Step("LayOutPass: the layout pass before the idle frame");
        window.UpdateLayout();
        WaitForIdle(window.Dispatcher, IdleLimit);
        Step("LayOutPass: the layout pass after the idle frame");
        window.UpdateLayout();
    }

    /// <summary>
    /// #10515: a shown window's non-client size, its window rectangle less its client rectangle, in device-independent units. It comes from
    /// the window's handle, so the content's own size cannot reach it. A <see cref="Vector"/>, not a <see cref="Size"/>, so a negative
    /// reading reaches the check in <see cref="ShowAt"/> instead of the <see cref="Size"/> constructor's exception.
    /// </summary>
    private static Vector NonClientFrame(Window window)
    {
        var handle = new System.Windows.Interop.WindowInteropHelper(window).Handle;
        var name = window.GetType().Name;
        Assert.True(handle != IntPtr.Zero, $"ShowAt: the {name} window has no handle after its show (#10515).");
        Assert.True(
            GetWindowRect(handle, out var outerRect),
            $"ShowAt: GetWindowRect failed for the {name} window, error {System.Runtime.InteropServices.Marshal.GetLastPInvokeError()} (#10515).");
        Assert.True(
            GetClientRect(handle, out var clientRect),
            $"ShowAt: GetClientRect failed for the {name} window, error {System.Runtime.InteropServices.Marshal.GetLastPInvokeError()} (#10515).");
        var source = PresentationSource.FromVisual(window)
            ?? throw new InvalidOperationException($"ShowAt: the {name} window has no presentation source after its show (#10515).");
        var width = outerRect.Right - outerRect.Left - clientRect.Right + clientRect.Left;
        var height = outerRect.Bottom - outerRect.Top - clientRect.Bottom + clientRect.Top;
        return source.CompositionTarget.TransformFromDevice.Transform(new Vector(width, height));
    }

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Sequential)]
    private struct NativeRect
    {
        public int Left;
        public int Top;
        public int Right;
        public int Bottom;
    }

    [System.Runtime.InteropServices.DllImport("user32.dll", SetLastError = true)]
    [return: System.Runtime.InteropServices.MarshalAs(System.Runtime.InteropServices.UnmanagedType.Bool)]
    private static extern bool GetWindowRect(IntPtr hWnd, out NativeRect rect);

    [System.Runtime.InteropServices.DllImport("user32.dll", SetLastError = true)]
    [return: System.Runtime.InteropServices.MarshalAs(System.Runtime.InteropServices.UnmanagedType.Bool)]
    private static extern bool GetClientRect(IntPtr hWnd, out NativeRect rect);

    private static void ShowUnactivated(Window window)
    {
        window.ShowActivated = false;
#pragma warning disable RS0030 // The one Window.Show() in test code: every test window is shown through here (#8289).
        window.Show();
#pragma warning restore RS0030
    }

    /// <summary>
    /// Runs a dispatcher frame until an application-idle operation runs, for at most <paramref name="limit"/>. When the limit passes
    /// the test fails alone, saying what it waited for and how many dispatcher operations ran meanwhile, and the shared thread stays usable.
    /// </summary>
    internal static void WaitForIdle(Dispatcher dispatcher, TimeSpan limit) => WaitForIdle(dispatcher, limit, DispatcherPriority.ApplicationIdle);

    /// <summary>
    /// <see cref="WaitForIdle(Dispatcher, TimeSpan)"/> at a chosen <paramref name="idlePriority"/>. An overload, not an optional
    /// parameter: an optional <see cref="DispatcherPriority"/> stores a constant of a WindowsBase type in this method's metadata, and
    /// the nightly test map's AltCover (Mono.Cecil) cannot resolve WindowsBase when it rewrites the assembly. It failed every test-map
    /// shard from nightly 569 on with "Failed to resolve System.Windows.Threading.DispatcherPriority".
    /// </summary>
    internal static void WaitForIdle(Dispatcher dispatcher, TimeSpan limit, DispatcherPriority idlePriority)
    {
        var asked = limit;
        limit = StaHost.WithinGuard(limit, out var cut);
        var frame = new DispatcherFrame();
        var idle = false;
        var operations = 0;
        var lastPriority = DispatcherPriority.Invalid;
        var priorToLast = DispatcherPriority.Invalid;
        DispatcherHookEventHandler counter = (_, e) =>
        {
            operations++;
            priorToLast = lastPriority;
            lastPriority = e.Operation.Priority;
        };
        dispatcher.Hooks.OperationStarted += counter;

        /* Send priority and promoted by the dispatcher on every pass, so it fires even when the queue is never empty. */
        var expiry = new DispatcherTimer(DispatcherPriority.Send, dispatcher) { Interval = limit };
        expiry.Tick += (_, _) =>
        {
            /* The tick is itself an operation the counter saw; the message counts the dispatcher's work, not the guard's. */
            operations--;
            lastPriority = priorToLast;
            frame.Continue = false;
        };
        try
        {
            dispatcher.BeginInvoke(idlePriority, new Action(() =>
            {
                idle = true;
                frame.Continue = false;
            }));
            expiry.Start();
            Step("Settle: waiting in a dispatcher frame for application idle");
            Dispatcher.PushFrame(frame);
        }
        finally
        {
            expiry.Stop();
            dispatcher.Hooks.OperationStarted -= counter;
        }

        if (!idle)
        {
            throw new TimeoutException(
                $"The dispatcher did not reach {(idlePriority == DispatcherPriority.ApplicationIdle ? "application idle" : idlePriority.ToString())} within {limit.TotalMilliseconds:0} ms: it ran {operations} operations meanwhile"
                + (operations == 0 ? " (none: the frame was not woken to run what the window queued)" : $", the last at priority {lastPriority}")
                + ". Work queued ahead of idle without end looks like the second; a pump that never wakes looks like the first (#6216, #6333)."
                + (cut is null ? "" : $" The wait was cut from {asked.TotalMilliseconds:0} ms to {limit.TotalMilliseconds:0} ms: {cut} (#7968)."));
        }
    }

    /// <summary>
    /// For a test that must own its thread: waits for the gate and returns the token that releases it. Not re-entrant, and not to
    /// be called from a body already running in <see cref="Run(Action)"/>.
    /// </summary>
    internal static IDisposable EnterExclusive() => s_host.EnterExclusive();
}

/// <summary>
/// The machinery behind <see cref="StaTestThread"/>: one lazily started background STA thread running a dispatcher, and the gate.
/// The suites use the single instance behind <see cref="StaTestThread"/>; the host's own tests make their own, so the hang guard
/// can be proven without leaving the shared thread stuck for the rest of the process.
/// </summary>
internal sealed class StaHost
{
    internal TimeSpan HangGuard { get; set; } = TimeSpan.FromSeconds(180);

    /// <summary>
    /// #7600: how long the render engine start-up ahead of the first body may take before the calling test fails naming the start-up. Separate from
    /// <see cref="HangGuard"/>, which a host's own test shortens to prove the guard on a body: the start-up costs seconds on a cold runner, so a body
    /// guard of 300 ms must never have to cover it. Settable so a test can force the overrun.
    /// <para>#10461: 420 s. The start takes 0.1 s to 12.5 s on a green hosted leg, and on 12-04 two hosted starts took 192 s and 274 s and then returned.
    /// 420 s clears the slowest by more than 1.5 times. A leg runs a Darling.Tests process and then a Lite.Tests process, each paying its own start, so
    /// two starts at the guard (840 s) and the slowest green leg's test step (1,018 s) still end inside the step's 32 minutes (1,920 s). A start that
    /// never returns still trips the guard, at 420 s.</para>
    /// </summary>
    internal TimeSpan StartUpGuard { get; set; } = TimeSpan.FromSeconds(420);

    /// <summary>
    /// #8433: whether this host's start-up creates the process's <see cref="Application"/> on its own thread, ahead of the first body, so the theme
    /// guard can watch the application's merged dictionaries before any body merges. True for the suites' shared host. False for a host a test makes
    /// for itself: its thread is shut down when the test ends, and an <see cref="Application"/> whose dispatcher has ended would still be
    /// <see cref="Application.Current"/> for the rest of the process, with every window the shared thread makes after that outside its window list.
    /// </summary>
    internal bool CreatesApplication { get; init; }

    /// <summary>
    /// #7600: when given, the start-up does not return until this is set, after its window has shown and closed, so a host test can make the start-up
    /// overrun <see cref="StartUpGuard"/> for certain. The engine's own cost cannot be relied on for that: in a process where an earlier host has loaded
    /// it, the window shows and closes in 0 ms, inside even a 1 ms guard. Null for the suites' shared host.
    /// </summary>
    internal ManualResetEventSlim? StartUpHold { get; init; }

    /// <summary>
    /// #10145: how the guard reads the watcher count, on the host thread, before a body and after its drain. The suites' shared host reads the real
    /// <see cref="AccessibleNames.WatcherCount"/>. A host's own test gives a reader it moves by hand, to prove the guard fails a body that leaves the
    /// count up without a product path that leaks one (#10148 closed the last).
    /// </summary>
    internal Func<int> WatcherCount { get; init; } = () => AccessibleNames.WatcherCount;

    /* A SemaphoreSlim, not a Monitor: a test may be async, so the releasing thread is not promised to be the taking one. */
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly object _startLock = new();
    private readonly List<Exception> _strays = new();
    private Dispatcher? _dispatcher;
    private volatile string? _stuckTest;

    /* #7600: the host thread's start, completing with its dispatcher once the render engine start-up queued ahead of every body has run. */
    private Task<Dispatcher>? _starting;
    private const string RenderEngineStartUp = "WPF's render engine start-up, before the first test body";

    /* #7600: the job the guard gave up on. It completes when the body AND the host's drain have returned, which is when the thread is
       free again, so FailIfStuck lifts the refusal then. Read and written under _stuckLock together with _stuckTest. */
    private Task? _stuckJob;
    private readonly object _stuckLock = new();

    /* #7968: when the running body's hang guard started (Environment.TickCount64), 0 while no body runs. A bounded wait inside the body
       reads it to stop before the guard does, whatever the body spent before the wait began. */
    private long _bodyBegan;

    /* The host whose body is running on this thread. The host thread runs one body at a time, and an async body resumes on it. */
    [ThreadStatic]
    private static StaHost? t_running;

    /* #6216: what the hang guard reports about a body that did not return. The host thread writes the dispatcher counters (the hooks run
       on it); the body writes the step; the caller reads them all once the guard expires. */
    private volatile string _step = "";
    private long _stepTick;
    private long _opsStarted;
    private long _opsCompleted;
    private long _lastStartedTick;
    private volatile DispatcherOperation? _lastStarted;
    private int _nativeThreadId;
    private volatile Thread? _thread;

    internal string? StuckTest => _stuckTest;

    /// <summary>Names the step the running body has reached, for the hang guard's message. See <see cref="StaTestThread.Step"/>.</summary>
    internal void Step(string what)
    {
        _step = what;
        Interlocked.Exchange(ref _stepTick, Environment.TickCount64);
    }

    /// <summary>
    /// #7968: a wait the body makes with its own limit (<see cref="StaTestThread.WaitForIdle(Dispatcher, TimeSpan)"/>) must end before the hang guard
    /// does, or the guard fires first and strands the shared thread instead of failing the one test. A body that spends its first half minute building
    /// a window then waits 30 s more, and the second half of that wait is past the guard. This returns <paramref name="limit"/> cut to what the running
    /// body's guard has left, less a tenth of the guard so the wait's own failure (and the body's drain) can finish first; never under a quarter second.
    /// Off the host thread, or outside a body, it returns <paramref name="limit"/> unchanged. <paramref name="cut"/> says why it was cut, or is null.
    /// </summary>
    internal static TimeSpan WithinGuard(TimeSpan limit, out string? cut)
    {
        cut = null;
        var host = t_running;
        var began = host is null ? 0 : Interlocked.Read(ref host._bodyBegan);
        if (host is null || began == 0)
        {
            return limit;
        }

        var used = TimeSpan.FromMilliseconds(Environment.TickCount64 - began);
        var room = host.HangGuard - used - host.HangGuard / 10;
        var bound = room < TimeSpan.FromMilliseconds(250) ? TimeSpan.FromMilliseconds(250) : room;
        if (bound >= limit)
        {
            return limit;
        }

        cut = $"the body had used {used.TotalMilliseconds:0} ms of its {host.HangGuard.TotalMilliseconds:0} ms hang guard before it began waiting, so the wait ends before the guard does and fails this test alone";
        return bound;
    }

    /// <summary>The dispatcher of the host thread (starting the thread if it is not yet). For the host's own tests.</summary>
    internal Dispatcher HostDispatcher => EnsureThread();

    internal void Run(Action body) => RunCore(() => { WithoutSyncContext(body); return Task.CompletedTask; });

    internal T Run<T>(Func<T> body)
    {
        T result = default!;
        RunCore(() => { WithoutSyncContext(() => result = body()); return Task.CompletedTask; });
        return result;
    }

    /// <summary>
    /// A synchronous body runs with no synchronization context, as it did on a thread of its own that never ran a dispatcher. Inside the
    /// dispatcher's own callback the current context is the dispatcher's, and a body that blocks on a task (<c>.GetAwaiter().GetResult()</c>)
    /// whose awaits capture it would wait for the very thread it is blocking. A frame the body pushes installs its own context for the
    /// frame's life and restores this one, so a pumping body is unaffected.
    /// </summary>
    private static void WithoutSyncContext(Action body)
    {
        var prior = SynchronizationContext.Current;
        SynchronizationContext.SetSynchronizationContext(null);
        try
        {
            body();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(prior);
        }
    }

    internal void Run(Func<Task> body) => RunCore(body);

    internal IDisposable EnterExclusive()
    {
        _gate.Wait();
        return new Releaser(_gate);
    }

    /// <summary>Ends the host thread's dispatcher, once a start-up still in flight (one a host test holds, then releases on its way out) has returned. Only for a host a test made for itself.</summary>
    internal void Shutdown() =>
        _starting?.ContinueWith(
            started => started.Result.BeginInvokeShutdown(DispatcherPriority.Send),
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnRanToCompletion,
            TaskScheduler.Default);

    private static string GuardText(TimeSpan guard) => guard < TimeSpan.FromSeconds(1) ? $"{guard.TotalMilliseconds:0} ms" : $"{guard.TotalSeconds:0} s";

    private void RunCore(Func<Task> body)
    {
        FailIfStuck();
        _gate.Wait();
        try
        {
            FailIfStuck();
            var dispatcher = EnsureThread();
            ExceptionDispatchInfo? error = null;
            lock (_strays)
            {
                _strays.Clear();
            }

            var began = Environment.TickCount64;
            StaTestThread.BodyTest = CurrentTestName();
            Interlocked.Exchange(ref _bodyBegan, began);
            var opsAtStart = Interlocked.Read(ref _opsStarted);
            var engineLoadedAtStart = StaThreadProbe.RenderEngineLoaded();
            _step = "(the body named no step)";
            Interlocked.Exchange(ref _stepTick, began);
            /* #8395: a theme change inside the body is recorded against the calling test. The shared host's start-up created the Application
               (#8433), so the hook exists before the first body; the count after the body covers a host that leaves the body to create it. */
            var applicationExistedBefore = Application.Current is not null;
            ApplicationThemeGuard.Observe();
            var finished = dispatcher.InvokeAsync(() => Job(body, e => error = e)).Task.Unwrap();
            if (!finished.Wait(HangGuard))
            {
                var name = CurrentTestName();
                lock (_stuckLock)
                {
                    _stuckJob = finished;
                    _stuckTest = name;
                }

                throw new TimeoutException(
                    $"WPF test body did not return within {GuardText(HangGuard)}: {name}. The shared STA test thread is stuck inside it, "
                    + "so every WPF test that starts while it is still inside fails at once naming this test (#5602). "
                    + DescribeStuckBody(opsAtStart, engineLoadedAtStart));
            }

            ApplicationThemeGuard.ObserveAfterBody(applicationExistedBefore);
            error?.Throw();
            lock (_strays)
            {
                if (_strays.Count > 0)
                {
                    var strays = _strays.ToArray();
                    _strays.Clear();
                    throw new AggregateException("Work the test queued on the dispatcher threw while the shared STA thread ran it (#5602):", strays);
                }
            }
        }
        finally
        {
            StaTestThread.BodyTest = null;
            Interlocked.Exchange(ref _bodyBegan, 0);
            _gate.Release();
        }
    }

    /// <summary>The body, then the cleanup. Never throws: the body's exception is handed back for the caller to rethrow with its stack.</summary>
    private async Task Job(Func<Task> body, Action<ExceptionDispatchInfo> fail)
    {
        t_running = this;
        var watchersBefore = WatcherCount();
        var bodyFailed = false;
        try
        {
            await body();
        }
        catch (Exception ex)
        {
            bodyFailed = true;
            fail(ExceptionDispatchInfo.Capture(ex));
        }

        try
        {
            /* #6632: the drain runs in the body's own dispatcher operation, so without its own step a drain that stuck would be
               reported under the body's last step. */
            Step("the host's drain after the body: closing leftover windows, then waiting for application idle");
            CloseLeftoverWindows();
            await Dispatcher.Yield(DispatcherPriority.ApplicationIdle);

            /* #10145: a body that failed on its own may have stopped before its cleanup, so its leftovers are not judged. */
            if (!bodyFailed)
            {
                StaWatcherGuard.Judge(watchersBefore, WatcherCount(), CurrentTestClass());
            }
        }
        catch (Exception ex)
        {
            fail(ExceptionDispatchInfo.Capture(ex));
        }
        finally
        {
            t_running = null;
        }
    }

    /// <summary>A test that failed before its own <c>Close()</c> leaves a window (and its HWND) behind; the next test must not meet it.</summary>
    private static void CloseLeftoverWindows()
    {
        foreach (PresentationSource source in PresentationSource.CurrentSources)
        {
            if (source.RootVisual is Window window && window.Dispatcher == Dispatcher.CurrentDispatcher)
            {
                window.Close();
            }
        }
    }

    private void FailIfStuck()
    {
        var stuck = _stuckTest;
        if (stuck is not null)
        {
            /* #7600: a body that returns late (two PR runs on 11-04: 68 s and 126 s, in bodies that normally take well under a second)
               leaves the thread free again, its dispatcher drained. Refusing every later test for the rest of the process turned one slow
               body into a whole leg of failures. The slow body's own test still fails at the guard, naming itself, and a test that asks
               while the body is still inside it is still refused at once. */
            lock (_stuckLock)
            {
                if (_stuckJob is { IsCompleted: true })
                {
                    _stuckJob = null;
                    _stuckTest = null;
                    return;
                }
            }

            throw new InvalidOperationException(
                $"The shared WPF STA test thread was stranded by a body that did not return within its hang guard: {stuck}. This test did not run (#5602). "
                + "That body has not returned yet (#6632), and a later test runs once it does (#7600).");
        }
    }

    private static string? CurrentTestClass() => TestContext.Current.TestClass?.TestClassName;

    private static string CurrentTestName() => TestContext.Current.Test?.TestDisplayName ?? "(test name unavailable)";

    private static readonly TimeSpan s_sampleWindow = TimeSpan.FromMilliseconds(250);
    private static readonly System.Reflection.FieldInfo? s_operationMethod =
        typeof(DispatcherOperation).GetField("_method", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);

    [System.Runtime.InteropServices.DllImport("kernel32.dll")]
    private static extern uint GetCurrentThreadId();

    /// <summary>
    /// #6216: what another thread can read about a body that did not return. .NET Core cannot capture another thread's stack, and a
    /// thread stuck in a native call or a message loop has none to show, so this reports what is observable: the last step the body
    /// named, what the dispatcher has been doing (a run of operations that never ends, one operation that never finishes, or nothing at
    /// all), and whether the thread is burning CPU or waiting. It samples for a quarter second, so "burning" means it is still going now.
    /// </summary>
    private string DescribeStuckBody(long opsAtStart, bool engineLoadedAtStart)
    {
        try
        {
            var step = _step;
            var stepAgo = Environment.TickCount64 - Interlocked.Read(ref _stepTick);
            var startedBefore = Interlocked.Read(ref _opsStarted);
            var cpuBefore = ReadThread(out _, out _);
            var countersBefore = ReadProbe(StaThreadProbe.ReadCounters);
            var stackBefore = ReadText(() => StaThreadProbe.NativeStack(_nativeThreadId));
            Darling.Tests.TestWait.Elapse(s_sampleWindow);
            var startedAfter = Interlocked.Read(ref _opsStarted);
            var cpuAfter = ReadThread(out var threadState, out var inWait);
            var countersAfter = ReadProbe(StaThreadProbe.ReadCounters);
            var stackAfter = ReadText(() => StaThreadProbe.NativeStack(_nativeThreadId));
            var renderThreads = ReadText(() => StaThreadProbe.RenderThreadStacks(_nativeThreadId));
            var running = startedAfter - Interlocked.Read(ref _opsCompleted);
            var last = _lastStarted;
            var lastName = last is null
                ? "none"
                : $"priority {last.Priority}{(s_operationMethod?.GetValue(last) is Delegate d ? $", {d.Method.DeclaringType?.Name}.{d.Method.Name}" : "")}, "
                    + $"{Environment.TickCount64 - Interlocked.Read(ref _lastStartedTick)} ms ago";
            var cpu = cpuAfter - cpuBefore;
            var ran = startedAfter - startedBefore;
            /* #7081: operations started during the sample are the proof the dispatcher is still working, whatever CPU the thread got. Under load a
               pumping thread can get well under half of the window's CPU, and the CPU reading alone called that a wait. CPU only tells the
               two no-progress cases apart: one call burning CPU, or a thread with nothing to do. A spinner the scheduler kept off the CPU for the
               sample is not in the wait state, so a thread that is not waiting counts as spinning too. */
            var verdict = ran > 0
                ? "it is still running dispatcher work that does not end"
                : (cpu.TotalMilliseconds >= s_sampleWindow.TotalMilliseconds / 2 || !inWait
                    ? "it is spinning inside one call"
                    : "it is waiting, and the dispatcher has nothing to run");
            return $"Where it was: the body's last step was \"{step}\", named {stepAgo} ms ago. "
                + $"The dispatcher started {startedBefore - opsAtStart} operations during the body and {ran} more in the next {s_sampleWindow.TotalMilliseconds:0} ms, "
                + $"{running} of them still running; the last it started was {lastName}. "
                + $"The thread is {threadState} and used {cpu.TotalMilliseconds:0} ms of CPU in those {s_sampleWindow.TotalMilliseconds:0} ms, so {verdict} (#6216). "
                + DescribeWhere(stackBefore, stackAfter, countersBefore, countersAfter, engineLoadedAtStart, renderThreads);
        }
        catch (Exception ex)
        {
            return $"(where the body was could not be read: {ex.GetType().Name}: {ex.Message}) (#6216)";
        }
    }

    /// <summary>
    /// #7600: the two hangs of 11-04 were slow bodies (126 s and 68 s, then they returned) waiting with no CPU, which the step names could not
    /// explain. This adds what names the wait: the runtime's own state for the thread (WaitSleepJoin is a .NET wait on a lock, an event or a
    /// task; Running with an operating-system wait is a native call or a message wait), its native stack at the start and the end of the
    /// sample (the same frames twice is a thread parked in one call, not one that makes slow progress), and the process counters around it.
    /// The three stalls of 11-06 then showed the thread waiting in <c>wpfgfx_cor3!MilComposition_SyncFlush</c> for WPF's render thread, early in a
    /// fresh process, in bodies of one TextBlock or one small window. So the message also says whether the render engine was already loaded when
    /// the body began (a body that loads it pays the engine's start-up) and carries the render thread's own stack, which names what it waited on.
    /// </summary>
    private string DescribeWhere(
        string stackBefore, string stackAfter, Result<StaThreadProbe.Counters> before, Result<StaThreadProbe.Counters> after, bool engineLoadedAtStart, string renderThreads)
    {
        var managed = _thread is { } thread ? thread.ThreadState.ToString() : "(the thread object was not kept)";
        var counters = before.Failure is null && after.Failure is null
            ? StaThreadProbe.Describe(before.Value, after.Value, s_sampleWindow)
            : $"(the process counters could not be read: {before.Failure ?? after.Failure})";
        var moved = stackBefore == stackAfter ? "the same at the start of the sample" : $"different at the start of the sample: {stackBefore}";
        return $"The runtime's state for the thread is {managed}. Its native stack, leaf first, was {stackAfter}, and it was {moved}. {counters} "
            + $"WPF's render engine ({StaThreadProbe.RenderEngine}) was {(engineLoadedAtStart ? "already" : "not yet")} loaded when the body began. {renderThreads}";
    }

    private static string ReadText(Func<string> read)
    {
        try
        {
            return read();
        }
        catch (Exception ex)
        {
            return $"(could not be read: {ex.GetType().Name}: {ex.Message})";
        }
    }

    private static Result<T> ReadProbe<T>(Func<T> read)
    {
        try
        {
            return new Result<T>(read(), null);
        }
        catch (Exception ex)
        {
            return new Result<T>(default!, $"{ex.GetType().Name}: {ex.Message}");
        }
    }

    private readonly record struct Result<T>(T Value, string? Failure);

    /// <summary>The host thread's CPU time and state, read from the process's thread list by the native id taken when the thread started.</summary>
    private TimeSpan ReadThread(out string state, out bool inWait)
    {
        using var process = System.Diagnostics.Process.GetCurrentProcess();
        foreach (System.Diagnostics.ProcessThread thread in process.Threads)
        {
            if (thread.Id == _nativeThreadId)
            {
                inWait = thread.ThreadState == System.Diagnostics.ThreadState.Wait;
                state = inWait ? $"Wait ({thread.WaitReason})" : thread.ThreadState.ToString();
                return thread.TotalProcessorTime;
            }
        }

        inWait = true;
        state = "not in the process's thread list";
        return TimeSpan.Zero;
    }

    private Dispatcher EnsureThread()
    {
        var existing = _dispatcher;
        if (existing is not null)
        {
            return existing;
        }

        lock (_startLock)
        {
            if (_dispatcher is not null)
            {
                return _dispatcher;
            }

            var loadedBefore = StaThreadProbe.RenderEngineLoaded();
            var starting = _starting ??= StartThread();
            /* #7600: the wait is bounded by StartUpGuard, not HangGuard, so a host whose test shortened the hang guard measures only its body. */
            if (!starting.Wait(StartUpGuard))
            {
                /* #7600: the start-up is refused to later tests the way a stuck body is, and the refusal lifts the same way once it has returned. */
                lock (_stuckLock)
                {
                    _stuckJob = starting;
                    _stuckTest = RenderEngineStartUp;
                }

                throw new TimeoutException(
                    $"WPF's render engine did not start within {GuardText(StartUpGuard)}: the shared STA test thread shows and closes one window before its first test body, "
                    + "so the engine's start-up is paid once per process and outside every test's hang guard (#7600). It has not returned, and this test did not run. "
                    + DescribeStuckBody(0, loadedBefore));
            }

            _dispatcher = starting.Result;
            return _dispatcher;
        }
    }

    /// <summary>Starts the host thread. Its task completes, with the dispatcher, once the render engine start-up queued ahead of every body has run.</summary>
    private Task<Dispatcher> StartThread()
    {
        var started = new TaskCompletionSource<Dispatcher>(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            var dispatcher = Dispatcher.CurrentDispatcher;
            dispatcher.UnhandledException += (_, e) =>
            {
                lock (_strays)
                {
                    _strays.Add(e.Exception);
                }

                e.Handled = true;
            };
            /* #6216: the hang guard's message says what the dispatcher was doing, so every operation it starts is counted here. */
            dispatcher.Hooks.OperationStarted += (_, e) =>
            {
                Interlocked.Increment(ref _opsStarted);
                Interlocked.Exchange(ref _lastStartedTick, Environment.TickCount64);
                _lastStarted = e.Operation;
            };
            dispatcher.Hooks.OperationCompleted += (_, _) =>
            {
                Interlocked.Increment(ref _opsCompleted);
            };
            _nativeThreadId = (int)GetCurrentThreadId();
            _thread = Thread.CurrentThread;
            dispatcher.BeginInvoke(DispatcherPriority.Send, new Action(() =>
            {
                StartRenderEngine();
                if (StartUpHold is { } hold)
                {
                    Step("holding the start-up for the host's own test until it releases it");
                    hold.Wait();
                }

                started.SetResult(dispatcher);
            }));
            Dispatcher.Run();
        })
        {
            Name = "StaTestThread",
            /* Background: a stuck body must not keep the test process alive after the run returns. */
            IsBackground = true,
        };
        thread.SetApartmentState(ApartmentState.STA);
        thread.Start();
        return started.Task;
    }

    /// <summary>
    /// #7600: in every leg's result file the first WPF body of the process paid WPF's render engine start-up (5 to 12 s on a green leg, 61 to 126 s on
    /// the five stalled ones, the thread waiting in <c>wpfgfx_cor3!MilComposition_SyncFlush</c> for the render thread) and every later WPF test was fast.
    /// Showing and closing one window makes the first MediaContext, loads the engine, starts its render thread and makes the first composition round
    /// trip, so that cost is paid once per process, here, before any body, and never inside a test's hang guard. The duration goes to the leg's log.
    /// <para>#8433: the suites' shared host also creates the process's <see cref="Application"/> here, on this thread, with the shutdown mode every
    /// body's own <c>new Application</c> sets, and hands it to <see cref="ApplicationThemeGuard"/>, so the guard watches its merged dictionaries before
    /// the first body can merge into them. The window shown next is the application's first and main window until it closes.</para>
    /// </summary>
    private void StartRenderEngine()
    {
        var loaded = StaThreadProbe.RenderEngineLoaded();
        var began = Environment.TickCount64;
        Step("starting WPF's render engine: showing and closing one window before the first test body");
        try
        {
            if (CreatesApplication)
            {
                _ = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
                ApplicationThemeGuard.Observe();
            }

            var window = new Window { Width = 50, Height = 50 };
            StaTestThread.ShowOffScreen(window);
            window.Close();
            Console.WriteLine(
                $"StaTestThread: WPF's render engine {(loaded ? "was already loaded, and a first window showed and closed" : "started, with a first window shown and closed,")} "
                + $"in {Environment.TickCount64 - began} ms before the first test body (#7600).");
        }
        catch (Exception ex)
        {
            /* The bodies find out for themselves what WPF cannot do here; the start-up only reports it. */
            Console.WriteLine($"StaTestThread: WPF's render engine start-up failed after {Environment.TickCount64 - began} ms: {ex.GetType().Name}: {ex.Message} (#7600).");
        }
    }

    private sealed class Releaser(SemaphoreSlim gate) : IDisposable
    {
        private int _released;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _released, 1) == 0)
            {
                gate.Release();
            }
        }
    }
}

/// <summary>
/// #10145: state a WPF body leaves on the shared STA thread stays there for every body after it, so a later test that reads that state as an
/// absolute count passes or fails with the class order. <see cref="AccessibleNames.WatcherCount"/> is such state: it is per thread, rises when a
/// row or cell is first sized, and falls only when that element unloads. A tab laid out with <c>Measure</c> and <c>Arrange</c> and no window never
/// loads, so never unloads, and its watchers stay (583 from one picker class, which turned #10142 red). <see cref="Judge"/> runs on the host
/// thread after each body and its drain and fails the test that raised the count. The fix is to host the content in a <c>Window</c> and close it,
/// or to unload what the body sized. A test class that has to leave watchers for a reason goes on <see cref="Allowed"/>, with the reason.
/// </summary>
internal static class StaWatcherGuard
{
    /// <summary>Test class names (as xunit reports them) that may leave watchers on the shared thread, each with why.</summary>
    internal static readonly Dictionary<string, string> Allowed = new(StringComparer.Ordinal)
    {
    };

    internal static void Judge(int before, int after, string? testClass, IReadOnlyDictionary<string, string>? allowed = null)
    {
        if (after <= before || (testClass is not null && (allowed ?? Allowed).ContainsKey(testClass)))
        {
            return;
        }

        throw new InvalidOperationException(
            $"This WPF test body left {after - before} accessible-name text watchers on the shared STA thread ({before} before, {after} after its drain) (#10145). "
            + "They stay for every test that runs after it, and a test that reads the count as an absolute number then depends on class order. "
            + "Host the content in a Window and Close it in a finally, or raise Unloaded on what the body sized, so the count returns to where it started. "
            + "A test that must leave them goes on StaWatcherGuard.Allowed with the reason.");
    }
}
