/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Common;
using PerformanceMonitor.Ui;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>#13975: the rings on the points of the Query Store duration trend that were read only in part.</summary>
public sealed class PartialPointMarksTests
{
    [Fact]
    public void Rings_AreOnThePartialPoints_AndNotOnAnIntervalThatJustEnded()
    {
        var now = new DateTime(2026, 3, 10, 12, 5, 0, DateTimeKind.Unspecified);
        (DateTime Start, DateTime? End, double? Covered)[] points =
        [
            (now.AddMinutes(-305), now.AddMinutes(-245), 1800),
            (now.AddMinutes(-245), now.AddMinutes(-185), null),
            (now.AddMinutes(-185), now.AddMinutes(-125), 600),
            (now.AddMinutes(-65), now.AddMinutes(-5), 3300),
        ];
        var xs = points.Select(p => p.Start.ToOADate()).ToArray();
        double[] ys = [4, 5, 6, 7];
        var endedBy = QueryStorePartialPoints.EndedBy(now);
        var partial = Enumerable.Range(0, points.Length).Where(i => QueryStorePartialPoints.IsPartial(points[i].Start, points[i].End, points[i].Covered, endedBy)).ToArray();

        using var plot = new ScottPlot.Plot();
        PartialPointMarks.Add(plot, xs, ys, partial, "#2EAEF1");
        Assert.Empty(plot.Legend.GetItems());
        Assert.Empty(ChartExportRows.Of(plot));

        var rings = Assert.Single(plot.GetPlottables<ScottPlot.Plottables.Scatter>());
        Assert.Equal(new[] { (xs[0], 4d), (xs[2], 6d) }, rings.Data.GetScatterPoints().Select(p => (p.X, p.Y)).ToArray());
        Assert.Equal(0, rings.LineWidth);
        Assert.Equal(new[] { xs[0], xs[2] }, PartialPointMarks.Details(xs, partial)!.Keys.Order().ToArray());
    }

    [Fact]
    public void NoPartialPoint_DrawsNothing()
    {
        using var plot = new ScottPlot.Plot();
        PartialPointMarks.Add(plot, [1, 2], [3, 4], [], "#2EAEF1");

        Assert.Empty(plot.GetPlottables());
        Assert.Null(PartialPointMarks.Details([1, 2], []));
    }
}
