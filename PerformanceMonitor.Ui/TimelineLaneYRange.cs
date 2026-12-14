/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The Y range of an Overview timeline lane that has no fixed limits (#10497). The lane pads the data's range by a tenth, and by at
/// least one unit so a flat series is not a line on the plot's edge. That padding alone gives a flat series at a large value a two-unit
/// range, which ScottPlot labels every half unit, so its whole-number labels would read 18,001, 18,000, 18,000, 18,000, 17,999. So the
/// padded range is held to <see cref="ChartYSpan"/>'s floor (2 % of the value's magnitude, at least one unit), so a flat or nearly flat lane gets
/// ticks a whole step apart. A lane whose range is already at least the floor keeps the range the padding gave it.
/// </summary>
internal static class TimelineLaneYRange
{
    /// <summary>The lane's Y range for a series spanning <paramref name="minVal"/>..<paramref name="maxVal"/>.</summary>
    internal static (double Min, double Max) Compute(double minVal, double maxVal)
    {
        var padding = Math.Max((maxVal - minVal) * 0.1, 1);
        return ChartYSpan.Widen(Math.Max(0, minVal - padding), maxVal + padding);
    }

    /// <summary>Sets <paramref name="plot"/>'s Y limits to <see cref="Compute"/>'s range for the series.</summary>
    internal static void Apply(ScottPlot.Plot plot, double minVal, double maxVal)
    {
        var (min, max) = Compute(minVal, maxVal);
        plot.Axes.SetLimitsY(min, max);
    }
}
