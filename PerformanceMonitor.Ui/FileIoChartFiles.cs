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

    private static List<IGrouping<string, T>> Flagged<T>(IEnumerable<T> points, Func<T, string> fileKey, Func<T, bool> flag)
        => points
            .Where(flag)
            .GroupBy(fileKey)
            .ToList();
}
