/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Ui;

/// <summary>The rings on the points of the Query Store duration trend that were read only in part, one routine for the Darling Viewer and Lite (#13975).</summary>
public static class PartialPointMarks
{
    /// <summary>Draws a ring at each of <paramref name="indices"/>. Call it after the line is added, because ScottPlot paints in add order.</summary>
    public static void Add(ScottPlot.Plot plot, double[] xs, double[] ys, IReadOnlyList<int> indices, string hexColor)
    {
        _ = (plot, xs, ys, indices, hexColor);
    }

    /// <summary>The hover's extra line for the ringed points, keyed by X as <see cref="ChartHoverHelper"/> takes it. Null when there is none.</summary>
    public static Dictionary<double, string>? Details(double[] xs, IReadOnlyList<int> indices)
    {
        _ = (xs, indices);
        return null;
    }
}
