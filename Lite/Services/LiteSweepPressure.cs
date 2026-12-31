/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Common;

namespace PerformanceMonitorLite.Services;

/// <summary>Lite's sweep-pressure figures, one method for <c>get_collection_health</c> and the Sweep Pressure sub-tab.</summary>
internal static class LiteSweepPressure
{
    /// <summary>
    /// The roll-up and the heaviest collectors over the health rows. A collector this engine does not run, one switched off (#13511)
    /// or one with no run in the window is left out. Lite charges every other row, daily ones included.
    /// </summary>
    internal static (SweepPressure Pressure, IReadOnlyList<HeaviestCollectorRow> Heaviest) From(IEnumerable<CollectorHealthRow> rows)
    {
        var running = rows.Where(r => !r.EngineGated && !r.SwitchedOff && !r.NoRunInWindow).ToList();
        return (
            SweepPressureClassifier.Compute(running.Select(r => (r.CollectorName, r.AvgDurationMs, r.P95DurationMs, r.FrequencyMinutes))),
            SweepHeaviest.Of(running.Select(r => (r.CollectorName, r.AvgDurationMs, r.P95DurationMs, r.P95DurationMs, r.MaxDurationMs, r.FrequencyMinutes))));
    }
}
