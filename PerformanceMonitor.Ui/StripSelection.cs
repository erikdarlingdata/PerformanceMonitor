/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Ui;

/// <summary>The part of a time-range strip's selection a press takes hold of.</summary>
public enum StripGrip { None, Start, End, Middle }

/// <summary>
/// #13506: the arithmetic of the selection on a time-range strip, shared by the Viewer's and Lite's <c>TimeRangeSlicerControl</c>.
/// Positions are parts of the strip in [0, 1].
/// </summary>
public static class StripSelection
{
    /// <summary>The narrowest selection a gesture makes. One that is narrower already keeps its own width as the limit.</summary>
    public const double MinRange = 0.02;

    /// <summary>
    /// What a press at <paramref name="x"/> takes, all in pixels. A handle reaches <paramref name="reach"/> outward, and inward no more
    /// than a third of the selection, so both handles and the middle of a small selection stay within reach.
    /// </summary>
    public static StripGrip GripAt(double x, double left, double right, double reach)
    {
        var inward = Math.Min(reach, (right - left) / 3);
        if (x >= left - reach && x <= left + inward) return StripGrip.Start;
        if (x >= right - inward && x <= right + reach) return StripGrip.End;
        return x > left && x < right ? StripGrip.Middle : StripGrip.None;
    }

    /// <summary>The start after its handle moved by <paramref name="delta"/> from a selection of [start, end].</summary>
    public static double DragStart(double start, double end, double delta) =>
        Math.Clamp(start + delta, 0, Math.Max(0, end - Math.Min(MinRange, end - start)));

    /// <summary>The end after its handle moved by <paramref name="delta"/> from a selection of [start, end].</summary>
    public static double DragEnd(double start, double end, double delta) =>
        Math.Clamp(end + delta, Math.Min(1, start + Math.Min(MinRange, end - start)), 1);
}
