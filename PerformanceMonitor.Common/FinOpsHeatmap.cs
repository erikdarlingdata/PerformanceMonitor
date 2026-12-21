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

namespace PerformanceMonitor.Common
{
    /// <summary>
    /// One (object, day) size sample feeding the FinOps object-growth heatmap. <see cref="ReservedMb"/> is the absolute reserved
    /// footprint for that object on that day (summed across its indexes by the read layer), not a per-day delta (#1138).
    /// </summary>
    public readonly record struct FinOpsObjectDaySample(string ObjectKey, DateTime Day, double ReservedMb);

    /// <summary>
    /// A long-form series pivoted into the dense matrix the heatmap renderer consumes. Row index 0 is the bottom row (the
    /// query-heatmap renderer's <c>FlipVertically = true</c>), so callers pass row keys bottom-to-top. Columns are days,
    /// ascending: the distinct sample days, or every calendar day after <see cref="FinOpsHeatmapBuilder.WithEveryCalendarDay"/>.
    /// </summary>
    public sealed class FinOpsHeatmapMatrix
    {
        public double[,] Intensities { get; init; } = new double[0, 0];
        public string[] RowLabels { get; init; } = Array.Empty<string>();
        public DateTime[] Days { get; init; } = Array.Empty<DateTime>();

        public bool IsEmpty => RowLabels.Length == 0 || Days.Length == 0;
    }

    /// <summary>
    /// Pure shaping helpers for the FinOps heatmaps (#1138), in Common so Dashboard and Lite share one top-N ranking, pivot and
    /// color-scale implementation.
    /// </summary>
    public static class FinOpsHeatmapBuilder
    {
        /// <summary>
        /// Ranks objects by growth descending and returns the top-N keys. Ties break on the key (ordinal) for a deterministic result.
        /// The heatmap reverses it for bottom-to-top row order.
        /// </summary>
        public static List<string> RankTopGrowers(IEnumerable<(string Key, double Growth)> growthByKey, int topN)
        {
            if (growthByKey == null) throw new ArgumentNullException(nameof(growthByKey));
            if (topN < 0) topN = 0;

            return growthByKey
                .OrderByDescending(x => x.Growth)
                .ThenBy(x => x.Key, StringComparer.Ordinal)
                .Take(topN)
                .Select(x => x.Key)
                .ToList();
        }

        /// <summary>
        /// Pivots long-form (object, day, reserved) samples into a dense [rows, cols] matrix. Rows follow
        /// <paramref name="rowKeysBottomToTop"/> (index 0 = bottom), columns are the distinct sample days ascending. A cell with no
        /// sample stays 0.0, which the renderer maps to a blank (NaN) cell (#1138 M2). Samples with an unknown key are ignored and
        /// duplicate (key, day) pairs are summed.
        /// </summary>
        public static FinOpsHeatmapMatrix BuildMatrix(
            IReadOnlyList<string> rowKeysBottomToTop,
            IEnumerable<FinOpsObjectDaySample> samples)
        {
            if (rowKeysBottomToTop == null) throw new ArgumentNullException(nameof(rowKeysBottomToTop));
            if (samples == null) throw new ArgumentNullException(nameof(samples));

            var sampleList = samples as IReadOnlyList<FinOpsObjectDaySample> ?? samples.ToList();

            var rowIndex = new Dictionary<string, int>(StringComparer.Ordinal);
            for (int i = 0; i < rowKeysBottomToTop.Count; i++)
                rowIndex[rowKeysBottomToTop[i]] = i; // last write wins on accidental dupes

            var days = sampleList
                .Select(s => s.Day)
                .Distinct()
                .OrderBy(d => d)
                .ToArray();

            var colIndex = new Dictionary<DateTime, int>();
            for (int c = 0; c < days.Length; c++)
                colIndex[days[c]] = c;

            int rows = rowKeysBottomToTop.Count;
            var intensities = new double[rows, days.Length];

            foreach (var s in sampleList)
            {
                if (!rowIndex.TryGetValue(s.ObjectKey, out int r)) continue;
                if (!colIndex.TryGetValue(s.Day, out int c)) continue;
                intensities[r, c] += s.ReservedMb; // sum guards accidental same-(key,day) duplicates
            }

            return new FinOpsHeatmapMatrix
            {
                Intensities = intensities,
                RowLabels = rowKeysBottomToTop.ToArray(),
                Days = days
            };
        }

        /// <summary>
        /// <paramref name="matrix"/> with a column for every calendar day from its first day to its last. A day with no sample
        /// (a collection gap) gets a blank column, so the day axis reads as a calendar.
        /// </summary>
        public static FinOpsHeatmapMatrix WithEveryCalendarDay(FinOpsHeatmapMatrix matrix)
        {
            if (matrix == null) throw new ArgumentNullException(nameof(matrix));
            if (matrix.IsEmpty) return matrix;

            var first = matrix.Days[0].Date;
            int span = (matrix.Days[^1].Date - first).Days + 1;
            if (span <= matrix.Days.Length) return matrix;

            int rows = matrix.Intensities.GetLength(0);
            var cells = new double[rows, span];
            for (int c = 0; c < matrix.Days.Length; c++)
            {
                int at = (matrix.Days[c].Date - first).Days;
                if (at < 0 || at >= span) continue;
                for (int r = 0; r < rows; r++)
                    cells[r, at] += matrix.Intensities[r, c];
            }

            return new FinOpsHeatmapMatrix
            {
                Intensities = cells,
                RowLabels = matrix.RowLabels,
                Days = Enumerable.Range(0, span).Select(i => first.AddDays(i)).ToArray()
            };
        }

        /// <summary>True when column <paramref name="column"/> of <paramref name="matrix"/> holds no value in any row: a day no object
        /// had a sample on, which is a collection gap and not one object's missing day.</summary>
        public static bool IsGapDay(FinOpsHeatmapMatrix matrix, int column)
        {
            if (matrix == null) throw new ArgumentNullException(nameof(matrix));
            if (column < 0 || column >= matrix.Intensities.GetLength(1)) return false;

            for (int r = 0; r < matrix.Intensities.GetLength(0); r++)
            {
                if (matrix.Intensities[r, column] > 0) return false;
            }

            return true;
        }

        /// <summary>
        /// Puts every cell of a heatmap matrix into one of <paramref name="bandCount"/> discrete bands, the discrete form of the
        /// desktop's colour scale. A cell above 0 is placed by <c>floor(t * bandCount)</c> (clamped to <c>bandCount - 1</c>), where
        /// <c>t</c> normalizes <c>log1p(value)</c> across the whole matrix from the smallest positive cell to the largest. When every
        /// positive cell is equal there is no range and they all take band 0. A cell of 0, with no sample, or non-finite has no band
        /// (null) and is left out of the range. <paramref name="bandCount"/> below 1 throws
        /// <see cref="ArgumentOutOfRangeException"/> and a null <paramref name="matrix"/> throws <see cref="ArgumentNullException"/>.
        /// </summary>
        public static int?[,] MatrixLogBands(FinOpsHeatmapMatrix matrix, int bandCount)
        {
            if (matrix == null) throw new ArgumentNullException(nameof(matrix));
            ArgumentOutOfRangeException.ThrowIfLessThan(bandCount, 1);

            int rows = matrix.Intensities.GetLength(0);
            int cols = matrix.Intensities.GetLength(1);
            var bands = new int?[rows, cols];

            double smallest = double.PositiveInfinity;
            double largest = double.NegativeInfinity;
            for (int r = 0; r < rows; r++)
            {
                for (int c = 0; c < cols; c++)
                {
                    double v = matrix.Intensities[r, c];
                    if (!(v > 0) || double.IsInfinity(v)) continue;
                    if (v < smallest) smallest = v;
                    if (v > largest) largest = v;
                }
            }
            if (double.IsPositiveInfinity(smallest)) return bands;

            double low = Math.Log(1 + smallest);
            double span = Math.Log(1 + largest) - low;
            for (int r = 0; r < rows; r++)
            {
                for (int c = 0; c < cols; c++)
                {
                    double v = matrix.Intensities[r, c];
                    if (!(v > 0) || double.IsInfinity(v)) continue;
                    if (!(span > 0))
                    {
                        bands[r, c] = 0;
                        continue;
                    }
                    int band = (int)Math.Floor((Math.Log(1 + v) - low) / span * bandCount);
                    bands[r, c] = Math.Clamp(band, 0, bandCount - 1);
                }
            }
            return bands;
        }

        /// <summary>
        /// Per-column color intensities (0..1) on a log1p scale, normalized to the column max. A column whose max is 0 yields all
        /// zeros (the divide-by-zero guard, #1138). Negative values clamp to 0. Each wait-type column scales independently so a quiet
        /// column never washes out under a loud one.
        /// </summary>
        public static double[] ColumnLogIntensities(IReadOnlyList<long> values)
        {
            if (values == null) throw new ArgumentNullException(nameof(values));

            var result = new double[values.Count];
            long max = 0;
            for (int i = 0; i < values.Count; i++)
                if (values[i] > max) max = values[i];

            if (max <= 0) return result; // all zero — guard against divide-by-zero

            double denom = Math.Log(1 + max);
            for (int i = 0; i < values.Count; i++)
            {
                long v = values[i];
                result[i] = v <= 0 ? 0.0 : Math.Log(1 + v) / denom;
            }
            return result;
        }
    }
}
