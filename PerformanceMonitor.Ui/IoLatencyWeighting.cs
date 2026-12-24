/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Ui;

/// <summary>
/// The one-figure-per-time latency the Overview "I/O Latency ms" lane draws from several files' points: the I/O-weighted
/// mean of each file's ratio (total stall over total operations), counting only files that had operations at that time.
/// A plain average would count a log file with no reads as a 0 ms read.
/// </summary>
public static class IoLatencyWeighting
{
    /// <summary>
    /// The sum of latency times operations over the sum of operations, for the files in <paramref name="points"/> that had
    /// operations. Returns 0 when none did.
    /// </summary>
    public static double Weighted(IEnumerable<(double LatencyMs, long Operations)> points)
    {
        double stall = 0;
        double operations = 0;
        foreach (var (latencyMs, ops) in points)
        {
            if (ops <= 0)
            {
                continue;
            }

            stall += latencyMs * ops;
            operations += ops;
        }

        return operations > 0 ? stall / operations : 0;
    }
}
