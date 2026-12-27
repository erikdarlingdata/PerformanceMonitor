/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using ScottPlot;
using ScottPlot.Plottables;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The gap-aware way to add a TIME series line (#1944): identical to <c>Add.Scatter</c> except the line breaks where
/// the data has a collection gap (see <see cref="TimeSeriesGaps"/>).
///
/// <para>Use this for every series whose X axis is time. Non-time scatters (histograms, zero-lines, pixel-space
/// annotations) keep plain <c>Add.Scatter</c>, since a cadence belongs to collection timestamps.</para>
/// </summary>
public static class TimeSeriesPlotExtensions
{
    /// <summary>
    /// Adds a scatter line whose segments break across collection gaps. Drop-in for <c>Add.Scatter(xs, ys)</c> on ascending
    /// time data, and returns the same <see cref="Scatter"/>.
    /// </summary>
    public static Scatter TimeSeries(this PlottableAdder add, double[] xs, double[] ys)
    {
        var (gapXs, gapYs) = TimeSeriesGaps.BreakAtGaps(xs, ys);
        return add.Line(gapXs, gapYs);
    }

    /// <summary>
    /// <see cref="TimeSeries(PlottableAdder, double[], double[])"/> for a series that changes grain at
    /// <paramref name="seamX"/> (an OADate, #7508). Only the Query Store Duration Trend passes one.
    /// </summary>
    public static Scatter TimeSeries(this PlottableAdder add, double[] xs, double[] ys, double? seamX)
    {
        var (gapXs, gapYs) = TimeSeriesGaps.BreakAtGaps(xs, ys, seamX);
        return add.Line(gapXs, gapYs);
    }

    /// <summary>
    /// <see cref="TimeSeries(PlottableAdder, double[], double[])"/> that also breaks at <paramref name="outages"/>, the spans in which
    /// no series of the chart drew a point (#8644, <see cref="TimeSeriesGaps.OutagesAcross"/>).
    /// </summary>
    public static Scatter TimeSeries(this PlottableAdder add, double[] xs, double[] ys, IReadOnlyList<(double From, double To)> outages)
    {
        var (gapXs, gapYs) = TimeSeriesGaps.BreakAtGaps(xs, ys, outages);
        return add.Line(gapXs, gapYs);
    }

    private static TimeSeriesScatter Line(this PlottableAdder add, double[] xs, double[] ys)
    {
        var line = new TimeSeriesScatter(xs, ys) { Color = add.GetNextColor() };
        add.Plot.PlottableList.Add(line);
        return line;
    }
}
