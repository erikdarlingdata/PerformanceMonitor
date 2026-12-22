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
    /// A run of neighbouring marked points (above or below the band) is ONE mark, drawn as a thicker stretch
    /// of the lane's own line in the anomaly colour, and a lone marked point is one small dot (#7678). A 6 px
    /// circle per point turned a quiet lane into a solid row of dots. <paramref name="indices"/> ascend, and
    /// neighbours are one index apart.
    /// <para>
    /// Call AFTER the lane's own series is added: ScottPlot paints in add order and the mark must sit over the
    /// 1.5 px line. A run splits at the same collection gap as the line (<see cref="TimeSeriesGaps.GapThreshold"/>),
    /// so no segment crosses a hole. <paramref name="times"/> must be the lane's FULL series, where the
    /// threshold comes from.
    /// </para>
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
