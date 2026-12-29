/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>The rings on the points of the Query Store duration trend that were read only in part, one routine for the Darling Viewer and Lite (#13975).</summary>
public static class PartialPointMarks
{
    /// <summary>Draws a ring at each of <paramref name="indices"/>. Call it after the line is added, because ScottPlot paints in add order.</summary>
    public static void Add(ScottPlot.Plot plot, double[] xs, double[] ys, IReadOnlyList<int> indices, string hexColor)
    {
        if (indices.Count == 0) return;

        // Plain scatter: TimeSeries would put a point into every gap between the rings.
        var rings = plot.Add.Scatter(indices.Select(i => xs[i]).ToArray(), indices.Select(i => ys[i]).ToArray());
        rings.Color = ScottPlot.Color.FromHex(hexColor);
        rings.LineWidth = 0;
        rings.MarkerShape = ScottPlot.MarkerShape.OpenCircle;
        rings.MarkerSize = 11;
        rings.MarkerLineWidth = 2;
        // The line holds the same points, so the CSV export and the axis start must not read them again.
        ChartAxisStart.Baseline(rings);
    }

    /// <summary>The hover's extra line for the ringed points, keyed by X as <see cref="ChartHoverHelper"/> takes it. Null when there is none.</summary>
    public static Dictionary<double, string>? Details(double[] xs, IReadOnlyList<int> indices)
    {
        if (indices.Count == 0) return null;

        var details = new Dictionary<double, string>();
        foreach (var i in indices) details[xs[i]] = QueryStorePartialPoints.PointText;
        return details;
    }
}
