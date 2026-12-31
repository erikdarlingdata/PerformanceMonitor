/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Threading;
using PerformanceMonitor.Ui;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// The Darling viewer, a Postgres client of the central store. MainWindow owns data startup: it loads the viewer's sliver
/// of darling.json (<see cref="ViewerSettings"/>) and connects on first render. App startup applies the saved color theme
/// through <see cref="ThemeManager"/> so copied Lite XAML resolves its theme keys, and <see cref="ThemeManager.CurrentTheme"/>
/// drives whether <c>ChartStyle</c> draws dark or light chrome. The shared <see cref="SingleInstanceCoordinator"/> surfaces
/// the existing window on a second launch, and a newer Velopack build launched over an older one takes over.
/// </summary>
public partial class App : Application
{
    private const string MutexName = "PerformanceMonitorDarlingViewer_SingleInstance";
    private const string ExitForUpgradeEventName = "PerformanceMonitorDarlingViewer_ExitForUpgrade";
    private const string ShowWindowEventName = "PerformanceMonitorDarlingViewer_ShowWindow";
    private SingleInstanceCoordinator? _instanceCoordinator;
    private SingleInstanceSignal? _instanceSignal;

    protected override void OnStartup(StartupEventArgs e)
    {
        /* #2005: the headless --test flag runs the #1954 connection self-test (provenance block + the
           six-layer ladder) to the console and the log, then exits with 0/1 — no window, no theme, no
           single-instance dance (a diagnostics run must not surface or fight the running viewer).
           Blocking here is fine: nothing UI exists yet, and Shutdown before base.OnStartup prevents
           StartupUri from ever creating MainWindow (the second-instance pattern below). */
        if (HeadlessSelfTest.IsRequested(e.Args))
        {
            /* Task.Run is LOAD-BEARING, found the hard way on the first live SSM run: OnStartup executes on
               the STA UI thread, which already carries WPF's DispatcherSynchronizationContext — so awaiting
               RunAsync directly posts its continuations to a dispatcher this GetResult() is blocking, the
               classic WPF sync-over-async deadlock (the process hung forever with exit code never written).
               Task.Run hops the whole ladder onto the thread pool, where continuations resume freely. */
            var exitCode = System.Threading.Tasks.Task.Run(
                    () => HeadlessSelfTest.RunAsync(HeadlessSelfTest.ExplicitConfigPath(e.Args)))
                .GetAwaiter().GetResult();
            Shutdown(exitCode);
            return;
        }

        /* Minimal file logging (ported from Lite's AppLogger) so the sidebar's View Log / Open Log
           Folder buttons have a real target and operator bug reports carry viewer diagnostics.

           Initialized HERE, ahead of the theme read below, rather than after the single-instance dance
           where it used to sit (#2434). That read is the viewer's FIRST touch of viewer-settings.json, so
           it is the first thing that can discover the file is unreadable — and ViewerLogger.Log drops
           anything enqueued before Initialize, which would have made the earliest and most useful
           diagnostic the one guaranteed to vanish. Nothing between here and its old position depends on
           the ordering: Initialize creates a directory and starts a timer, and it swallows its own
           failure. */
        ViewerLogger.Initialize();

        /* A custom view's composed read says here why it fell back or left a part out. */
        Storage.ComposeReadNotes.NoteFallbackSink = static (kind, site, ex) =>
            ViewerLogger.Warn("CustomViews", $"{site} fell back to raw ({kind}){(ex is null ? "" : ": " + ex.GetType().Name)}");
        Storage.ComposeReadNotes.WarnSink = static (message, ex) =>
            ViewerLogger.Warn("CustomViews", ex is null ? message : $"{message}: {ex.GetType().Name}");

        /* #5565: the grids' column filters survive a restart. The file holds logins, hosts and application names the
           reader ticked, so it lives under LOCAL application data (as Lite's does), not the roaming profile that
           viewer-preferences.json uses; a file an earlier build left in the roaming folder is moved over once. */
        ColumnFilterStore.Install(
            Path.Combine(Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData), "PerformanceMonitorDarling", "column-filters.json"),
            message => ViewerLogger.Warn("ColumnFilterStore", message),
            Path.Combine(Path.GetDirectoryName(ViewerPreferencesStore.DefaultFilePath())!, "column-filters.json"));

        /* #3577: the operator's per-theme color overrides live beside viewer-settings.json, in the viewer's
           own per-user directory - LOCAL to this machine, never in the store or the control plane, because
           a color is a preference of the person at this screen and not a fact about the fleet. The path
           and the log hooks go in BEFORE the first Apply so the very first paint carries them (the same
           no-flash reasoning as the theme itself); the watcher that re-applies an outside edit starts
           right after. */
        ThemeManager.OverridesFilePath = Path.Combine(
            Path.GetDirectoryName(ViewerAppSettingsStore.DefaultFilePath())!, ThemeColorOverrides.FileName);
        ThemeManager.LogWarning = message => ViewerLogger.Warn("Theme", message);
        BackgroundCancelSource.LogWarning = message => ViewerLogger.Warn("App", message);
        ThemeManager.LogInfo = message => ViewerLogger.Info("Theme", message);

        /* Apply the saved color theme through ThemeManager (App.xaml merges Dark as the design-time
           default) so ThemeManager owns the app-level merged dictionary at runtime, before StartupUri
           creates MainWindow. Reads the viewer-local settings directly (cheap JSON read) so the very
           first paint is already in the operator's chosen theme — no flash of Dark. Falls back to Dark
           on any error. Light / CoolBreeze are honored via the Settings window's theme selector. */
        try
        {
            ThemeManager.Apply(new ViewerAppSettingsStore().Load().ColorTheme);
        }
        catch
        {
            ThemeManager.Apply("Dark");
        }

        /* #10487: the themed keyboard focus cue becomes every control's default focus visual, as in Lite (#8222). */
        KeyboardFocusCue.Install(Current);

        ThemeManager.WatchOverridesFile();

        /* #1050 (companion to the ported tray's WindowResumeGuard): WPF's GPU render thread can zombie its
           surface across sleep/wake or RDP, leaving a live-but-blank window — now reachable in the viewer
           because minimize-to-tray can hide it. Software rendering removes the GPU dependency entirely; charts
           are unaffected (ScottPlot renders via SkiaSharp/CPU into a bitmap, not WPF's GPU path). Matches Lite. */
        System.Windows.Media.RenderOptions.ProcessRenderMode =
            System.Windows.Interop.RenderMode.SoftwareOnly;

        /* Single-instance with upgrade handoff (shared PerformanceMonitor.Ui coordinator, mirroring Lite /
           Dashboard). Runs before base.OnStartup creates the StartupUri window, so a second launch surfaces
           the existing window and exits instead of opening a duplicate viewer; a newer build launched over an
           older one closes it and takes over (Velopack upgrade). The viewer holds no exclusive local resource
           (it is a stateless Postgres read-client), so the exit-for-upgrade listener can open immediately. */
        _instanceCoordinator = new SingleInstanceCoordinator(new SingleInstanceOptions
        {
            MutexName = MutexName,
            ProcessName = "PerformanceMonitor.Darling.Viewer",
            ExitEventName = ExitForUpgradeEventName,
            SurfaceRunningInstance = () => SingleInstanceSignal.TrySignal(ShowWindowEventName),
            GracefulSelfExit = () => Dispatcher.BeginInvoke(new Action(Shutdown)),
            Prompts = new MessageBoxHandoffPrompts("Performance Monitor Darling"),
            AutoConfirm = Array.Exists(e.Args, a => string.Equals(a, HandoffArgs.AutoConfirm, StringComparison.OrdinalIgnoreCase)),
            Log = msg => { try { ViewerLogger.Info("SingleInstance", msg); } catch { /* logger not yet ready */ } },
        });

        if (!_instanceCoordinator.TryBecomeOwner())
        {
            /* #9197: the mutex could not be created or opened and no other instance is running. Not a hand-off to a
               running viewer: log the reason, show it in one dialog and exit non-zero, where a quiet exit 0 would look
               like a start that worked and then closed. */
            if (_instanceCoordinator.FailureReason is { } startFailure)
            {
                ViewerLogger.Error("SingleInstance", $"Start failed: {startFailure}");
                ViewerLogger.Flush();
                MessageBoxHandoffPrompts.ShowStartFailed("Performance Monitor Darling", startFailure);
                Shutdown(1);
                return;
            }

            Shutdown();
            return;
        }

        /* Own the "surface me" channel before the (possibly slow) first render, so a fast second launch finds
           it; a signal that lands before the window exists is a harmless no-op (the callback null-checks). */
        _instanceSignal = new SingleInstanceSignal(ShowWindowEventName, OnSurfaceWindowRequested);

        /* No risky exclusive init to protect, so let a newer build ask us to step aside for an upgrade now. */
        _instanceCoordinator.EnableUpgradeHandoff();

        ViewerLogger.Info("App", $"Starting PerformanceMonitor Darling Viewer v{Assembly.GetExecutingAssembly().GetName().Version}");

        /* Surface otherwise-invisible crashes into the log now that we have one. */
        DispatcherUnhandledException += OnDispatcherUnhandledException;
        AppDomain.CurrentDomain.UnhandledException += OnDomainUnhandledException;
        TaskScheduler.UnobservedTaskException += OnUnobservedTaskException;

        /* F17: tabs and column headers made of panels get an accessible name equal to their visible text. */
        PerformanceMonitor.Ui.AccessibleNames.Register();

        /* #6678: chart text is drawn at the window's DPI scale, not at 100% of device pixels. */
        PerformanceMonitor.Ui.ChartDisplayScale.Register();

        base.OnStartup(e);

        // Right-click selects the DataGrid row under the cursor app-wide, so context-menu actions
        // (e.g. View Stored Plan) act on the clicked row even after an auto-refresh cleared the selection.
        // (Lite/Dashboard already do this; the viewer's plan handlers read CurrentItem, so without it a
        // right-click could act on a different row than the one whose enablement was evaluated.)
        PerformanceMonitor.Ui.DataGridRowSelectionBehavior.Enable();
    }

    /// <summary>
    /// Invoked on <see cref="SingleInstanceSignal"/>'s background thread when a second launch asks to surface the window.
    /// Marshals to the UI thread and uses <see cref="MainWindow.SurfaceWindow"/>, which the tray Restore also uses, so a
    /// tray-hidden window is un-hidden the same way.
    /// </summary>
    private void OnSurfaceWindowRequested()
    {
        Dispatcher.BeginInvoke(new Action(() =>
        {
            if (Current.MainWindow is MainWindow window)
            {
                window.SurfaceWindow();
            }
        }));
    }

    protected override void OnExit(ExitEventArgs e)
    {
        ViewerLogger.Info("App", "Shutting down");
        _instanceSignal?.Dispose();
        _instanceCoordinator?.Dispose();
        ViewerLogger.Shutdown();
        base.OnExit(e);
    }

    private static void OnDispatcherUnhandledException(object sender, DispatcherUnhandledExceptionEventArgs e)
    {
        /* Silently swallow the Hardcodet TrayToolTip race condition (issue #422): showing the custom
           visual tooltip can throw "root Visual of a VisualTarget cannot have a parent" in
           Popup.CreateWindow, and it is harmless (the tooltip just does not show that one time). Setting
           e.Handled here on the Dispatcher path is what actually keeps the viewer alive. Ported from
           Lite's App.xaml.cs (562269f6 / 50257182) to restore Lite<->Darling parity. SystemTrayService sets no
           TrayToolTip (#9992), so the guard stays as a net for any other popup the tray library shows. */
        if (IsTrayToolTipCrash(e.Exception))
        {
            ViewerLogger.Warn("Dispatcher", "Suppressed Hardcodet TrayToolTip crash (issue #422)");
            e.Handled = true;
            return;
        }

        ViewerLogger.Error("App", "Unhandled UI exception", e.Exception);
    }

    private static void OnDomainUnhandledException(object sender, UnhandledExceptionEventArgs e)
    {
        var exception = e.ExceptionObject as Exception;

        /* Same #422 crash when it escapes the Dispatcher path (e.g. during tray-Exit shutdown after the
           Dispatcher hooks are torn down). AppDomain.UnhandledException cannot mark it handled, but the
           Dispatcher branch above catches the live case; log-and-return so it is not surfaced as a fatal
           domain crash. */
        if (exception != null && IsTrayToolTipCrash(exception))
        {
            ViewerLogger.Warn("AppDomain", "Suppressed Hardcodet TrayToolTip crash (issue #422)");
            ViewerLogger.FlushBeforeExit();
            return;
        }

        ViewerLogger.Error("App", "Unhandled domain exception", exception);
        /* The process ends after this handler, so no timer flush follows (#12590). */
        ViewerLogger.FlushBeforeExit();
    }

    private static void OnUnobservedTaskException(object? sender, UnobservedTaskExceptionEventArgs e)
    {
        /* Fire-and-forget Tasks (e.g. the discarded `_ = OpenPlanTab(...)` View-Plan loaders, #2870) that
           fault would otherwise vanish here -- Lite and the deprecated Dashboard already observe this, so
           Darling matching restores parity and keeps a failed plan load from failing silently. */
        ViewerLogger.Error("App", "Unobserved task exception", e.Exception);
        e.SetObserved(); /* Prevent process termination */
    }

    /// <summary>
    /// Detects the Hardcodet TrayToolTip race crash (#422): an ArgumentException from Popup.CreateWindow ("root Visual of a
    /// VisualTarget cannot have a parent") on the TaskbarIcon tooltip path. Matches Lite's detector.
    /// </summary>
    private static bool IsTrayToolTipCrash(Exception ex)
    {
        return ex is System.ArgumentException
            && ex.Message.Contains("VisualTarget")
            && ex.StackTrace?.Contains("TaskbarIcon") == true;
    }
}
