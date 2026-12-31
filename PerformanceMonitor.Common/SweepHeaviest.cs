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

namespace PerformanceMonitor.Common;

/// <summary>One row of the Heaviest Collectors panel, rounded as <c>get_collection_health</c> rounds its
/// <c>sweep_pressure.heaviest_collectors</c> (milliseconds to whole numbers, the budget share to one decimal).</summary>
public sealed record HeaviestCollectorRow(
    string Collector,
    double AvgDurationMs,
    double P95DurationMs,
    double MaxDurationMs,
    int FrequencyMinutes,
    double AmortizedMsPerMinute,
    double PctOfSweepBudgetPerRun);

/// <summary>The heaviest-collector ranking both apps run. Each app picks which collectors it passes in.</summary>
public static class SweepHeaviest
{
    /// <summary>The most collectors the panel lists.</summary>
    public const int Count = 3;

    /// <summary>
    /// Ranked by amortized contribution (average duration over cadence). "% of run budget" is the charged p95 floored at the
    /// mean against one sweep's budget (#2460).
    /// </summary>
    public static IReadOnlyList<HeaviestCollectorRow> Of(
        IEnumerable<(string Collector, double AvgMs, double P95Ms, double P95ChargedMs, double MaxMs, int FrequencyMinutes)> rows) =>
        rows
            .Where(r => r.FrequencyMinutes > 0 && r.AvgMs > 0)
            .OrderByDescending(r => r.AvgMs / r.FrequencyMinutes)
            .Take(Count)
            .Select(r => new HeaviestCollectorRow(
                r.Collector,
                Math.Round(r.AvgMs, 0),
                Math.Round(r.P95Ms, 0),
                Math.Round(r.MaxMs, 0),
                r.FrequencyMinutes,
                Math.Round(r.AvgMs / r.FrequencyMinutes, 0),
                Math.Round(SweepPressureClassifier.PeakRunMs(r.AvgMs, r.P95ChargedMs) / SweepPressureClassifier.SweepBudgetMs * 100.0, 1)))
            .ToList();
}
