/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Viewer;

public partial class ViewerServerTab
{
    /// <summary>
    /// Starts the "where does this grid's data start" probe for a PostgreSQL collector (#4966), beside the grid's read. The caller
    /// awaits it after the grid is drawn (<see cref="DataStartOrNullAsync"/>, <see cref="ShowEventDataStartAsync"/>), never inside
    /// the read's <c>Task.WhenAll</c>, so a probe that throws costs the banner and not the rows.
    /// <para>Returns a completed null for a window of at most <see cref="DurationTrendRouting.TruncationSlack"/>. Reads the table
    /// from <see cref="CollectorCatalog.All"/>, because it differs from the name (<c>pg_blocking</c> writes <c>pg_blocking_edges</c>).
    /// A name the catalog does not list faults the task, so it reads as unknown and never as not held (#12943).</para>
    /// </summary>
    private Task<DateTime?> StartPgDataStartProbe(string collectorName, DateTime startUtc, DateTime endUtc)
    {
        if (endUtc - startUtc <= DurationTrendRouting.TruncationSlack)
        {
            return Task.FromResult<DateTime?>(null);
        }

        var collector = CollectorCatalog.All.FirstOrDefault(c => string.Equals(c.Name, collectorName, StringComparison.Ordinal));
        return collector is null
            ? Task.FromException<DateTime?>(new ArgumentException($"'{collectorName}' is not a collector.", nameof(collectorName)))
            : _dataService.GetPgDataStartAsync(collector.TargetTable, _server.ServerId, startUtc, endUtc);
    }
}
