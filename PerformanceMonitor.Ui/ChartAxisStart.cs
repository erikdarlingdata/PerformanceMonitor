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
using ScottPlot;
using ScottPlot.Plottables;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// Where the X axis of a time chart starts (#7386): the LATER of the picked start and the server's data start (when it was
    /// first collected at all), so short history does not draw in one corner. The data start is never a series' first point,
    /// so a late-appearing wait keeps its quiet lead-in and stacked charts share one ruler.
    /// </summary>
    public static class ChartAxisStart
    {
        /// <summary>The shortest axis the data start may produce: two points of the slowest (15 minute) collector cadence. A data start
        /// nearer the end than this keeps the picked start, so data that began a minute ago does not give a chart one minute wide.</summary>
        public static readonly TimeSpan MinimumSpan = TimeSpan.FromMinutes(30);

        /// <summary>A small run-in before the first collection (one fiftieth of the span shown), so the first point is not drawn on the
        /// edge of the plot with half its marker cut off.</summary>
        private const int RunInDivisor = 50;

        /// <summary>
        /// The X axis start for [<paramref name="pickedStart"/>, <paramref name="pickedEnd"/>]. The picked start when
        /// <paramref name="dataStart"/> is null, at or before it, or at or after the picked end, or when the axis would
        /// be shorter than <see cref="MinimumSpan"/>. Otherwise the data start less its run-in, never before the picked start.
        /// </summary>
        public static DateTime XStart(DateTime pickedStart, DateTime pickedEnd, DateTime? dataStart)
        {
            if (dataStart is not DateTime first || first <= pickedStart || first >= pickedEnd)
            {
                return pickedStart;
            }

            var runIn = TimeSpan.FromTicks((pickedEnd - first).Ticks / RunInDivisor);
            var start = first - runIn;
            if (start < pickedStart)
            {
                start = pickedStart;
            }

            return pickedEnd - start < MinimumSpan ? pickedStart : start;
        }

        /// <summary><see cref="XStart(DateTime, DateTime, DateTime?)"/> for a chart whose X axis is held as OLE automation dates (the
        /// charts' own unit). Returns the axis start in the same unit, the picked start untouched when the data start does not move it.</summary>
        public static double XStart(double pickedStartOa, double pickedEndOa, DateTime? dataStart)
        {
            if (dataStart is null)
            {
                return pickedStartOa;
            }

            var picked = DateTime.FromOADate(pickedStartOa);
            var start = XStart(picked, DateTime.FromOADate(pickedEndOa), dataStart);
            return start == picked ? pickedStartOa : start.ToOADate();
        }

        /// <summary>The axis start of a chart that has to know it before it draws: the server's data start, or its own first event when that is
        /// older (#13512), so the axis holds every event of the picked range.</summary>
        public static double XStartWith(double pickedStartOa, double pickedEndOa, DateTime? dataStart, DateTime? firstEvent) =>
            XStart(pickedStartOa, pickedEndOa, dataStart is { } first && firstEvent < first ? firstEvent : dataStart);

        /// <summary>
        /// The earliest X a chart drew, or null. Read from the plottables, so a series reaching back past the server's data start
        /// (hourly tier, longer retention) is seen whichever reader fed it.
        /// <para>Only collected points count: hidden plottables, lines, spans (the hidden crosshair sits at X = 0), text and synthetic
        /// baselines (<see cref="Baseline"/>, <see cref="PaddedFrom"/>) would cancel the trim.</para>
        /// </summary>
        public static DateTime? EarliestPlotted(Plot plot)
        {
            double earliest = double.NaN;
            foreach (var plottable in plot.PlottableList)
            {
                if (!plottable.IsVisible || plottable is AxisLine or AxisSpan or Text)
                {
                    continue;
                }

                var left = Claims.TryGetValue(plottable, out var claim) ? claim.Value : plottable.GetAxisLimits().Left;
                if (double.IsFinite(left) && (double.IsNaN(earliest) || left < earliest))
                {
                    earliest = left;
                }
            }

            /* Outside the OLE date range it is not a time (a placeholder, a categorical axis), so it claims nothing. */
            return double.IsFinite(earliest) && earliest > MinOaDate && earliest < MaxOaDate ? DateTime.FromOADate(earliest) : null;
        }

        /// <summary>What a series says about its own earliest real point, for a series that carries points which are not data.</summary>
        private static readonly ConditionalWeakTable<IPlottable, StrongBox<double>> Claims = new();

        /// <summary>Marks a series that draws only a baseline, the flat zero line a chart with no rows in the window shows across
        /// [start, end]. It has no collected point, so it never decides where the axis starts (#7386).</summary>
        public static T Baseline<T>(T series) where T : IPlottable => PaddedFrom(series, double.NaN);

        /// <summary>True for a series marked by <see cref="Baseline"/>: it plots no collected point.</summary>
        public static bool IsBaseline(IPlottable series) => Claims.TryGetValue(series, out var claim) && double.IsNaN(claim.Value);

        /// <summary>Marks a series whose first and last points are padding at the window edges (a zero at the picked start so the line
        /// reaches the left edge) and whose first collected point is at <paramref name="firstRealOa"/>. The padding never decides where
        /// the axis starts (#7386). NaN means the series has no collected point at all.</summary>
        public static T PaddedFrom<T>(T series, double firstRealOa) where T : IPlottable
        {
            Claims.AddOrUpdate(series, new StrongBox<double>(firstRealOa));
            return series;
        }

        private const double MinOaDate = -657434;
        private const double MaxOaDate = 2958465;

        /// <summary>The data start a chart may use: the server's data start, or the earliest point the charts drew when that is
        /// older (#7386). A chart never hides a point it plotted, whichever relation it read. Null stays null: with no claim from the
        /// server the axis stays as picked.</summary>
        public static DateTime? CoverPlotted(DateTime? dataStart, params Plot[] plots)
        {
            if (dataStart is not DateTime first)
            {
                return null;
            }

            foreach (var plot in plots)
            {
                if (EarliestPlotted(plot) is DateTime plotted && plotted < first)
                {
                    first = plotted;
                }
            }

            return first;
        }

        /// <summary><see cref="XStart(double, double, DateTime?)"/> for a chart already drawn: the data start is moved back to the
        /// earliest point on <paramref name="plots"/> when that is older, so the axis never starts after a plotted point. The picked
        /// start stays the floor: points before the picked window were never shown.</summary>
        public static double XStart(double pickedStartOa, double pickedEndOa, DateTime? dataStart, params Plot[] plots) =>
            XStart(pickedStartOa, pickedEndOa, CoverPlotted(dataStart, plots));

        /// <summary><see cref="XStart(double, double, DateTime?, Plot[])"/> as instants.</summary>
        public static DateTime XStart(DateTime pickedStart, DateTime pickedEnd, DateTime? dataStart, params Plot[] plots) =>
            XStart(pickedStart, pickedEnd, CoverPlotted(dataStart, plots));

        /// <summary>The axis start for a chart whose first point can be an interval that began before the picked start and reaches into
        /// the range (#13035). That point moves the start back to itself less its run-in. Any later point leaves it as given.</summary>
        public static double CoverFirstInterval(Plot plot, double axisStartOa, double pickedStartOa, double pickedEndOa) =>
            EarliestPlotted(plot)?.ToOADate() is double first && first < pickedStartOa
                ? first - ((pickedEndOa - first) / RunInDivisor)
                : axisStartOa;

        /// <summary>For a chart a shared renderer drew with an axis start chosen before it plotted: moves the left edge back to the
        /// start <see cref="XStart(double, double, DateTime?, Plot[])"/> gives now that the points are on the plot. Returns true when it
        /// moved the axis, and the caller refreshes the chart.</summary>
        public static bool WidenToPlotted(Plot plot, double pickedStartOa, double pickedEndOa, DateTime? dataStart)
        {
            var want = XStart(pickedStartOa, pickedEndOa, dataStart, plot);
            var limits = plot.Axes.GetLimits();
            if (want >= limits.Left)
            {
                return false;
            }

            plot.Axes.SetLimitsX(want, limits.Right);
            return true;
        }
    }
}
