/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>A least squares line over (day, value) points, with day 0 at the as-of instant. The storage headroom forecast and the
/// PostgreSQL capacity forecast share it and the test that a short and a long line agree.</summary>
public sealed record TrendLine(double Slope, double Intercept, double ResidualSe, int Count, double MeanX, double Sxx)
{
    private const double AgreementConfidence = 0.95;

    public double ValueAt(double day) => Intercept + Slope * day;

    /// <summary>Half the prediction band's width at <paramref name="day"/>, at <paramref name="confidence"/>, with
    /// the t quantile at the residuals' n - 2 degrees of freedom. A line through exactly its points has no residual
    /// spread and a band of 0.</summary>
    public double HalfWidth(double day, double confidence) =>
        ResidualSe == 0
            ? 0
            : StudentT.TwoSidedQuantile(confidence, Count - 2) * ResidualSe
                * Math.Sqrt(1 + 1.0 / Count + (day - MeanX) * (day - MeanX) / Sxx);

    /// <summary>The line over points in time order, or null with fewer than <paramref name="minSamples"/> points or a span
    /// under <paramref name="minSpanDays"/>.</summary>
    public static TrendLine? Fit(IReadOnlyList<(double Day, double Value)> points, int minSamples, double minSpanDays)
    {
        if (points.Count < minSamples)
        {
            return null;
        }
        var span = points[^1].Day - points[0].Day;
        if (span < minSpanDays)
        {
            return null;
        }

        var meanX = points.Average(p => p.Day);
        var meanY = points.Average(p => p.Value);
        var sxx = points.Sum(p => (p.Day - meanX) * (p.Day - meanX));
        var sxy = points.Sum(p => (p.Day - meanX) * (p.Value - meanY));
        var slope = sxy / sxx;
        var intercept = meanY - slope * meanX;
        var sse = points.Sum(p =>
        {
            var r = p.Value - (intercept + slope * p.Day);
            return r * r;
        });
        var residualSe = points.Count > 2 ? Math.Sqrt(sse / (points.Count - 2)) : 0;
        return new TrendLine(slope, intercept, residualSe, points.Count, meanX, sxx);
    }

    /// <summary>How far the two lines are apart at <paramref name="day"/>, and how far they may be: the short line's 95% band,
    /// or <paramref name="floorShare"/> of <paramref name="room"/> when that is wider. <paramref name="scale"/> multiplies both lines.</summary>
    public static (double Gap, double Tolerance) Agreement(
        TrendLine shortLine, TrendLine longLine, double day, double scale, double room, double floorShare)
    {
        var gap = scale * Math.Abs(shortLine.ValueAt(day) - longLine.ValueAt(day));
        var tolerance = Math.Max(scale * shortLine.HalfWidth(day, AgreementConfidence), floorShare * room);
        return (gap, tolerance);
    }
}
