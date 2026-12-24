/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The marks the Overview lanes draw on points outside the baseline band, one routine for the Darling Viewer and Lite so the two cannot drift apart.
/// </summary>
public static class AnomalyMarks
{
    /// <summary>
    /// A run of neighbouring marked points is ONE mark, a thick stretch of the lane's line, and a lone point is one dot (#7678).
    /// <paramref name="indices"/> ascend.
    /// <para>Call AFTER the lane's series is added, since ScottPlot paints in add order. Runs split at the line's collection gaps
    /// (<see cref="TimeSeriesGaps.GapThreshold"/>). <paramref name="times"/> must be the FULL series, which sets the threshold.</para>
    /// </summary>
    public static void Add(ScottPlot.Plot plot, double[] times, double[] values, IReadOnlyList<int> indices)
    {
        var color = ScottPlot.Color.FromHex(ChartPalette.AccentColor("Anomaly"));
        var gap = times.Length > 0 ? TimeSeriesGaps.GapThreshold(times) : null;
        var start = 0;
        while (start < indices.Count)
        {
            var end = start;
            while (end + 1 < indices.Count && indices[end + 1] == indices[end] + 1
                && (gap is not double limit || times[indices[end + 1]] - times[indices[end]] <= limit)) end++;
            var count = end - start + 1;
            var runTimes = new double[count];
            var runValues = new double[count];
            Array.Copy(times, indices[start], runTimes, 0, count);
            Array.Copy(values, indices[start], runValues, 0, count);
            // Plain scatter: the run is already split at the lane's gaps, and TimeSeries would judge it against its own few points.
            var mark = plot.Add.Scatter(runTimes, runValues);
            mark.Color = color;
            if (count == 1)
            {
                mark.MarkerSize = 4;
                mark.MarkerShape = ScottPlot.MarkerShape.FilledCircle;
                mark.LineWidth = 0;
            }
            else
            {
                mark.MarkerSize = 0;
                mark.LineWidth = 3.5f;
            }
            start = end + 1;
        }
    }
}
