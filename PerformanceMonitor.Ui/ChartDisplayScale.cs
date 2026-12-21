/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Windows;
using System.Windows.Media;
using ScottPlot.WPF;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// #6678: ScottPlot.WPF paints into a device-pixel canvas and takes font sizes as device pixels, so at 250% scaling chart
    /// text was 40% of its size. <see cref="Apply(WpfPlot, double)"/> sets the plot's scale to the control's DPI scale,
    /// and <see cref="Register"/> applies it to every chart when first laid out and when its window changes monitor.
    /// The control's own <c>DisplayScale</c> is read once in its constructor, before it has a window, and never feeds the render.
    /// </summary>
    /// <remarks>
    /// <c>Plot.GetCoordinates</c> divides a DEVICE pixel by <c>ScaleFactor</c> itself. A caller that compares a pixel with the
    /// plot's LAYOUT rectangles (the legend panel) must divide by the scale first, see <see cref="ChartHoverHelper"/>.
    /// </remarks>
    public static class ChartDisplayScale
    {
        private static bool s_registered;

        /// <summary>The scale to draw at for a DPI scale: itself, or 1 when the DPI is unknown (zero, negative, NaN).</summary>
        public static float ScaleFor(double dpiScale) =>
            dpiScale > 0 && double.IsFinite(dpiScale) ? (float)dpiScale : 1f;

        /// <summary>
        /// Makes the chart's plot draw at <paramref name="dpiScale"/>. Returns true when the plot's scale changed, so the
        /// caller knows to refresh. Safe to call again after <c>WpfPlot.Reset()</c>, which swaps in a plot at scale 1.
        /// </summary>
        public static bool Apply(WpfPlot chart, double dpiScale)
        {
            var scale = ScaleFor(dpiScale);
            chart.DisplayScale = scale;
            if (Math.Abs(chart.Plot.ScaleFactor - scale) < 0.0001) return false;
            chart.Plot.ScaleFactor = scale;
            return true;
        }

        /// <summary>Applies the DPI scale of the chart's own window; for a chart that is already in the visual tree.</summary>
        public static bool Apply(WpfPlot chart) => Apply(chart, VisualTreeHelper.GetDpi(chart).DpiScaleX);

        /// <summary>
        /// Registers the handlers once for the process. Call it from the application's startup. SizeChanged, not Loaded, for
        /// the reason <see cref="AccessibleNames.Register"/> gives: WPF raises Loaded straight to an instance's own handlers.
        /// </summary>
        public static void Register()
        {
            if (s_registered) return;
            s_registered = true;
            EventManager.RegisterClassHandler(typeof(WpfPlot), FrameworkElement.SizeChangedEvent, new RoutedEventHandler(OnSized));
        }

        /// <summary>The charts of one window, held weakly, so a DPI change reaches the ones on tabs that are not showing.</summary>
        private sealed class WindowCharts
        {
            public readonly List<WeakReference<WpfPlot>> Charts = [];
        }

        private static readonly ConditionalWeakTable<Window, WindowCharts> s_windows = new();

        private static void OnSized(object sender, RoutedEventArgs e)
        {
            if (sender is not WpfPlot chart) return;
            if (Apply(chart)) chart.Refresh();
            Track(chart);
        }

        private static void Track(WpfPlot chart)
        {
            var window = Window.GetWindow(chart);
            if (window is null) return;

            if (!s_windows.TryGetValue(window, out var known))
            {
                known = new WindowCharts();
                s_windows.Add(window, known);
                window.DpiChanged += (_, args) => OnDpiChanged(known, args.NewDpi.DpiScaleX);
            }

            known.Charts.RemoveAll(w => !w.TryGetTarget(out _));
            foreach (var w in known.Charts)
            {
                if (w.TryGetTarget(out var seen) && ReferenceEquals(seen, chart)) return;
            }

            known.Charts.Add(new WeakReference<WpfPlot>(chart));
        }

        private static void OnDpiChanged(WindowCharts known, double dpiScale)
        {
            foreach (var w in known.Charts.ToArray())
            {
                if (w.TryGetTarget(out var chart) && Apply(chart, dpiScale)) chart.Refresh();
            }
        }
    }
}
