/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Runtime.InteropServices;
using System.Windows;
using System.Windows.Interop;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// The work area of the monitor a window is actually on, and the clamp that keeps a growing <c>SizeToContent</c> dialog
    /// inside it (#1891).
    ///
    /// <para><see cref="SystemParameters.WorkArea"/> always reports the primary monitor, so clamping against it (#1828, #1829)
    /// lets a dialog on a shorter second monitor grow to the primary's height and push its footer off-screen.</para>
    ///
    /// <para>Two Win32 P/Invokes rather than <c>System.Windows.Forms.Screen.FromHandle</c>: neither app references WinForms,
    /// and <c>UseWindowsForms</c> would add a second UI framework for one lookup.</para>
    ///
    /// <para>Never throws. A window with no HWND yet makes <c>MonitorFromWindow</c> answer about the wrong thing, so every
    /// path without a real answer returns <see cref="SystemParameters.WorkArea"/>.</para>
    /// </summary>
    public static class WindowWorkArea
    {
        private const int MonitorDefaultToNearest = 0x00000002;

        [DllImport("user32.dll", SetLastError = true)]
        private static extern IntPtr MonitorFromWindow(IntPtr hwnd, int dwFlags);

        [DllImport("user32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
        [return: MarshalAs(UnmanagedType.Bool)]
        private static extern bool GetMonitorInfoW(IntPtr hMonitor, ref MonitorInfo lpmi);

        [StructLayout(LayoutKind.Sequential)]
        private struct Rect32
        {
            public int Left;
            public int Top;
            public int Right;
            public int Bottom;
        }

        [StructLayout(LayoutKind.Sequential)]
        private struct MonitorInfo
        {
            public int cbSize;
            public Rect32 rcMonitor;
            public Rect32 rcWork;
            public int dwFlags;
        }

        /// <summary>
        /// The work area (screen minus taskbar and appbars) of the monitor <paramref name="window"/> is on, in WPF device-independent
        /// units, or <see cref="SystemParameters.WorkArea"/> when that cannot be determined (no HWND yet, or a Win32 call fails).
        ///
        /// <para>The DIP conversion is required: <c>GetMonitorInfo</c> answers in physical pixels while <c>Top</c> and
        /// <c>MaxHeight</c> are DIPs, so at 150% scaling an unconverted 2160-pixel work area lets a dialog claim 3240 physical
        /// pixels. The transform comes off the window's own <see cref="PresentationSource"/>, not a process-wide DPI.</para>
        /// </summary>
        public static Rect ForWindow(Window window)
        {
            if (window is null)
            {
                return SystemParameters.WorkArea;
            }

            try
            {
                var hwnd = new WindowInteropHelper(window).Handle;
                if (hwnd == IntPtr.Zero)
                {
                    return SystemParameters.WorkArea;
                }

                var monitor = MonitorFromWindow(hwnd, MonitorDefaultToNearest);
                if (monitor == IntPtr.Zero)
                {
                    return SystemParameters.WorkArea;
                }

                var info = new MonitorInfo { cbSize = Marshal.SizeOf<MonitorInfo>() };
                if (!GetMonitorInfoW(monitor, ref info))
                {
                    return SystemParameters.WorkArea;
                }

                var source = PresentationSource.FromVisual(window);
                var transform = source?.CompositionTarget?.TransformFromDevice;
                if (transform is null)
                {
                    return SystemParameters.WorkArea;
                }

                var topLeft = transform.Value.Transform(new Point(info.rcWork.Left, info.rcWork.Top));
                var bottomRight = transform.Value.Transform(new Point(info.rcWork.Right, info.rcWork.Bottom));
                var work = new Rect(topLeft, bottomRight);

                /* A zero-area answer is not an answer. Rather than hand back something that would clamp every
                   dialog to nothing, fall back like every other failure above. */
                return work.Width > 0 && work.Height > 0 ? work : SystemParameters.WorkArea;
            }
            catch (Exception)
            {
                /* Interop on a window being torn down can throw; a cosmetic clamp must never take the app
                   with it. The pre-#1891 behaviour is the floor. */
                return SystemParameters.WorkArea;
            }
        }

        /// <summary>
        /// Keeps <paramref name="window"/> inside its own monitor's work area: caps its height, and when top-anchored
        /// <c>SizeToContent</c> growth has pushed the bottom edge past the work area, pulls the window up so the footer stays
        /// visible. Shared by the two Add Server dialogs so they cannot drift.
        /// </summary>
        public static void Clamp(Window window)
        {
            if (window is null)
            {
                return;
            }

            var workArea = ForWindow(window);

            /* Guarded so re-clamping on every LocationChanged during a drag is a no-op once settled: assigning
               MaxHeight can itself resize a SizeToContent window, which would re-enter this method. */
            if (Math.Abs(window.MaxHeight - workArea.Height) > 0.5)
            {
                window.MaxHeight = workArea.Height;
            }

            var top = ClampTop(window.Top, window.ActualHeight, workArea);
            if (!double.IsNaN(top) && Math.Abs(window.Top - top) > 0.5)
            {
                window.Top = top;
            }
        }

        /// <summary>
        /// Where the window's top edge belongs given its height and work area: unchanged while the bottom edge fits, otherwise
        /// pulled up just enough, and never above the work area's top, since a dialog taller than the screen must lose its bottom
        /// rather than its title bar. The fits case needs the floor too (#9093): <c>CenterOwner</c> places a window by its
        /// declared height before <see cref="Clamp"/> shrinks <c>MaxHeight</c>, so a window can start above the work area.
        /// Split out of <see cref="Clamp"/> because a WPF <see cref="Window"/> needs an STA thread and this is arithmetic.
        /// </summary>
        internal static double ClampTop(double top, double actualHeight, Rect workArea) =>
            Math.Max(
                workArea.Top,
                top + actualHeight > workArea.Bottom
                    ? workArea.Bottom - actualHeight
                    : top);
    }
}
