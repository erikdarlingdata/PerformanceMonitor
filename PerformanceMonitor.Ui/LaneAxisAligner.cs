/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;

namespace PerformanceMonitor.Ui;

/// <summary>
/// Gives a stack of correlated timeline lanes ONE left-hand gutter, so their data areas start at the same X pixel (#2533).
/// </summary>
/// <remarks>
/// <para>
/// The Overview lanes are separate <c>WpfPlot</c> controls and each sizes its left gutter from its own tick labels, so
/// a lane reading <c>120,000</c> starts ~27 px right of one reading <c>0.4</c>. Syncing X limits does not fix that.
/// </para>
/// <para>
/// Mechanism: <c>Axes.Left.MinimumSize</c> at the widest lane's natural gutter. <c>Layout.Fixed</c> pins all four sides,
/// and the bottom lane needs more bottom room for the time labels. <c>LayoutEngines.MatchedDataRect</c> squeezes every lane to
/// the reference lane's gutter and clips wide labels. The width is measured, not a constant, so a stack reading single
/// digits does not pay for six-digit labels.
/// </para>
/// <para>
/// This half takes plain <see cref="ScottPlot.Plot"/>s with no WPF so a test can compare data rectangles headlessly.
/// <c>LaneAxisAligner.Wpf.cs</c> only picks the measuring height.
/// </para>
/// </remarks>
internal static partial class LaneAxisAligner
{
    /// <summary>
    /// Width of the throwaway measuring render. The left gutter depends on the Y tick labels, not the plot width (identical
    /// from 200 px to 3840 px, pinned by <c>LaneAxisAlignerTests</c>), so this is chosen to be cheap.
    /// </summary>
    internal const int MeasureWidth = 400;

    /// <summary>
    /// Height used when the lanes' real one is unknown (not laid out yet). A taller plot gets denser Y ticks, which can add a
    /// digit of width, so it errs generous: over-measuring costs at most one digit, under-measuring misaligns.
    /// </summary>
    internal const int FallbackMeasureHeight = 600;

    /// <summary>Clamp for a caller-supplied height, guarding a zero/absurd value from WPF layout.</summary>
    private const int MinMeasureHeight = 60;
    private const int MaxMeasureHeight = 4000;

    /// <summary>
    /// Measures every lane's natural left gutter and floors them all at the widest one. Takes plain
    /// <see cref="ScottPlot.Plot"/> objects and renders in memory.
    /// </summary>
    /// <param name="lanes">The stacked lanes, already carrying their final data and axis limits.</param>
    /// <param name="measureHeight">
    /// The height the lanes will really render at. The gutter is non-decreasing in height, so a taller value only
    /// over-reserves and a shorter one can misalign.
    /// </param>
    /// <returns>The shared gutter width in pixels, or 0 if nothing was aligned.</returns>
    internal static float AlignLeftGutters(IReadOnlyList<ScottPlot.Plot> lanes, float measureHeight)
    {
        if (lanes is null || lanes.Count == 0)
            return 0f;

        int height = (int)Math.Clamp(measureHeight, MinMeasureHeight, MaxMeasureHeight);

        try
        {
            /* Clear first, every time. MinimumSize is a FLOOR: left in place from a previous refresh it
               would ratchet - the stack would keep the gutter a six-digit spike once needed and never
               give it back when the values came down. */
            foreach (var plot in lanes)
                plot.Axes.Left.MinimumSize = 0f;

            float widest = 0f;
            foreach (var plot in lanes)
            {
                plot.RenderInMemory(MeasureWidth, height);
                widest = Math.Max(widest, plot.RenderManager.LastRender.Padding.Left);
            }

            foreach (var plot in lanes)
                plot.Axes.Left.MinimumSize = widest;

            return widest;
        }
        catch (Exception ex)
        {
            /* A measuring render is not worth losing the Overview over. Leave every lane un-floored -
               that is exactly the pre-#2533 behavior, correct data with a ragged left edge - rather than
               half-floored, which would misalign in a new and more confusing way. */
            Debug.WriteLine($"Lane gutter alignment skipped: {ex.Message}");
            foreach (var plot in lanes)
                plot.Axes.Left.MinimumSize = 0f;
            return 0f;
        }
    }
}
