/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;

namespace PerformanceMonitor.Ui
{
    /// <summary>
    /// The left-axis ticks of a chart of bytes. Labels scale by 1024, so a decimal step prints as 19.5 KB. The step here is a
    /// power of two, which prints as a whole number of its unit.
    /// </summary>
    public sealed class ByteTickGenerator : ScottPlot.ITickGenerator
    {
        private const double PixelsPerTick = 40;
        private readonly Func<double, string> _label;

        public ByteTickGenerator(Func<double, string> label) => _label = label;

        public ScottPlot.Tick[] Ticks { get; private set; } = Array.Empty<ScottPlot.Tick>();

        public int MaxTickCount { get; set; } = 10;

        public void Regenerate(
            ScottPlot.CoordinateRange range, ScottPlot.Edge edge, ScottPlot.PixelLength size,
            ScottPlot.Paint paint, ScottPlot.LabelStyle labelStyle)
        {
            var wanted = Math.Clamp((int)(size.Length / PixelsPerTick), 2, Math.Max(2, MaxTickCount));
            var ticks = new List<ScottPlot.Tick>();
            foreach (var position in Positions(Math.Min(range.Min, range.Max), Math.Max(range.Min, range.Max), wanted))
            {
                ticks.Add(ScottPlot.Tick.Major(position, _label(position)));
            }

            Ticks = ticks.ToArray();
        }

        /// <summary>The multiples of a power of two inside <paramref name="min"/>..<paramref name="max"/>, with no more than
        /// <paramref name="intervals"/> steps between them. The step is never under one byte.</summary>
        public static IReadOnlyList<double> Positions(double min, double max, int intervals)
        {
            var positions = new List<double>();
            if (!double.IsFinite(min) || !double.IsFinite(max) || max <= min)
            {
                return positions;
            }

            var step = Math.Pow(2, Math.Max(0, Math.Ceiling(Math.Log2((max - min) / Math.Max(1, intervals)))));
            for (var n = Math.Ceiling(min / step); n * step <= max; n++)
            {
                positions.Add((n * step) + 0.0);
            }

            return positions;
        }
    }
}
