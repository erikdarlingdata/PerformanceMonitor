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

namespace PerformanceMonitor.Ui;

/// <summary>
/// Which files the File I/O tab's two latency charts draw. The read flags each file as in its top ten by reads
/// (<c>read_rank &lt;= 10 AND total_reads &gt; 0</c>) or by writes, and each chart draws exactly the files flagged for it.
/// Re-ranking here would let busy write-only log files push data files off the read chart, and the points' own counts
/// skip rows with no interval, so a chart's ten could differ from the read's.
/// </summary>
public static class FileIoChartFiles
{
    /// <summary>The groups (one per file key) for the read chart: the files the read flagged as in its ten by reads. Each group's points are left as given.</summary>
    public static IReadOnlyList<IGrouping<string, T>> ReadChartFiles<T>(IEnumerable<T> points, Func<T, string> fileKey, Func<T, bool> inReadTen)
        => Flagged(points, fileKey, inReadTen);

    /// <summary>The write chart's files: the files the read flagged as in its ten by writes.</summary>
    public static IReadOnlyList<IGrouping<string, T>> WriteChartFiles<T>(IEnumerable<T> points, Func<T, string> fileKey, Func<T, bool> inWriteTen)
        => Flagged(points, fileKey, inWriteTen);

    /// <summary>
    /// One file's line: its points in time order, without those that have no latency because nothing was read or written (#13745).
    /// Empty when the file has none, and then the chart leaves it out. <c>Add.TimeSeries</c> decides where the line breaks, as for a missing bucket.
    /// </summary>
    public static (double[] Xs, double[] Ys) LatencyLine<T>(IEnumerable<T> points, Func<T, DateTime> time, Func<T, double?> latencyMs)
    {
        var xs = new List<double>();
        var ys = new List<double>();
        foreach (var point in points.OrderBy(time))
        {
            if (latencyMs(point) is double ms)
            {
                xs.Add(time(point).ToOADate());
                ys.Add(ms);
            }
        }

        return (xs.ToArray(), ys.ToArray());
    }

    /// <summary>Read plus write latency for the tempdb chart: a side with no operations adds nothing, and null when both had none.</summary>
    public static double? ReadPlusWrite(double? readMs, double? writeMs)
        => readMs is null && writeMs is null ? null : (readMs ?? 0) + (writeMs ?? 0);

    /// <summary>The tempdb latency chart's files: the twelve with the most read plus write latency over the range. A file with no reading has no line, so it takes no place.</summary>
    public static IReadOnlyList<IGrouping<string, T>> TempDbChartFiles<T>(IEnumerable<T> points, Func<T, string> fileKey, Func<T, double?> readMs, Func<T, double?> writeMs)
        => points
            .Where(p => ReadPlusWrite(readMs(p), writeMs(p)) is not null)
            .GroupBy(fileKey)
            .OrderByDescending(g => g.Sum(p => ReadPlusWrite(readMs(p), writeMs(p)) ?? 0))
            .Take(12)
            .ToList();

    private static List<IGrouping<string, T>> Flagged<T>(IEnumerable<T> points, Func<T, string> fileKey, Func<T, bool> flag)
        => points
            .Where(flag)
            .GroupBy(fileKey)
            .ToList();
}
