/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using ScottPlot;
using ScottPlot.DataSources;
using ScottPlot.Plottables;

namespace PerformanceMonitor.Ui;

/// <summary>
/// #13745: a point with a break on both sides has no line segment, so a line without markers draws a dot for it.
/// The other points keep the series' own marker size.
/// </summary>
internal sealed class TimeSeriesScatter(double[] xs, double[] ys) : Scatter(new ScatterSourceDoubleArray(xs, ys))
{
    private const float LoneDotSize = 5;

    private readonly Coordinates[] _lonePoints = LonePoints(xs, ys);

    public override void Render(RenderPack rp)
    {
        base.Render(rp);
        if (_lonePoints.Length == 0 || MarkerSize > 0)
        {
            return;
        }

        var dot = new MarkerStyle(MarkerShape.FilledCircle, LoneDotSize, LineColor);
        Drawing.DrawMarkers(rp.Canvas, rp.Paint, _lonePoints.Select(p => Axes.GetPixel(p)), dot);
    }

    private static Coordinates[] LonePoints(double[] xs, double[] ys)
    {
        var lone = new List<Coordinates>();
        for (var i = 0; i < ys.Length; i++)
        {
            if (!double.IsNaN(ys[i]) && (i == 0 || double.IsNaN(ys[i - 1])) && (i == ys.Length - 1 || double.IsNaN(ys[i + 1])))
            {
                lone.Add(new Coordinates(xs[i], ys[i]));
            }
        }

        return lone.ToArray();
    }
}
