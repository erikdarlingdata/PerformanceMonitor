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

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// #5449: the procedure_stats collector stores no row for a procedure in a cycle where it did no work. A line drawn across
/// that hole shows the busy minutes either side as constant activity. The chart adds the collector's runs with no row for this
/// procedure back as 0 points. The history grid is unchanged. Lite's twin is <c>ProcedureHistoryIdleRuns</c>.
/// </summary>
internal static class ViewerProcedureHistoryIdleRuns
{
    /// <summary>One SUCCESS run of the collector: its log time (<c>collection_log.collection_time</c>) and its logged duration.</summary>
    internal readonly record struct Run(DateTime Time, long DurationMs);

    /// <summary>
    /// The collector runs that left no row for the procedure, between its first and last stored row, as the time to plot each
    /// 0 at. Darling stamps a run's rows at its start and logs it after, so run k owns the rows in (previous run's log time,
    /// its own log time]. A run is idle when it falls inside the span and owns no row. The 0 goes at the log time minus the
    /// logged duration, so it never lands before the run's start. The duration only places the point, it never decides
    /// ownership. Runs outside the span are not returned, since a 0 there would be invented. Both lists ascending.
    /// </summary>
    internal static List<DateTime> IdleRunTimes(IReadOnlyList<DateTime> rowTimes, IReadOnlyList<Run> runs)
    {
        var idle = new List<DateTime>();
        if (rowTimes.Count == 0)
        {
            return idle;
        }

        var first = rowTimes[0];
        var last = rowTimes[rowTimes.Count - 1];
        var r = 0;
        for (var i = 1; i < runs.Count; i++)
        {
            var previous = runs[i - 1].Time;
            var logged = runs[i].Time;
            if (previous < first || logged >= last)
            {
                continue;
            }

            while (r < rowTimes.Count && rowTimes[r] <= previous)
            {
                r++;
            }

            if (r < rowTimes.Count && rowTimes[r] <= logged)
            {
                continue;
            }

            idle.Add(logged.AddMilliseconds(-runs[i].DurationMs));
        }

        return idle;
    }

    /// <summary>The history rows with an all-zero row added at each idle run, in time order, for the chart (not the grid).</summary>
    internal static List<ViewerProcedureStatsHistoryRow> ChartRows(
        IReadOnlyList<ViewerProcedureStatsHistoryRow> history, IReadOnlyList<DateTime> idleRunTimes)
    {
        if (idleRunTimes.Count == 0)
        {
            return history.ToList();
        }

        return history
            .Concat(idleRunTimes.Select(t => new ViewerProcedureStatsHistoryRow { CollectionTime = t }))
            .OrderBy(r => r.CollectionTime)
            .ToList();
    }
}
