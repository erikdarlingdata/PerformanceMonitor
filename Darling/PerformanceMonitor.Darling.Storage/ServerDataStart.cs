/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;
using System.Linq;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// When a server was first collected (#7386): the oldest <c>wait_stats</c> row for a SQL Server target, the oldest
/// <c>pg_database_stats</c> row for a PostgreSQL one, the tables <c>analyze_server</c> measures history depth on. The desktop viewer
/// and the web viewer's <c>/api/server-data-start</c> route run these two statements, so the charts and that gate agree.
///
/// <para>Each reads the oldest row in time order, not a <c>MIN</c>, so the ordered read can stop in the oldest chunk. $1 server_id.</para>
/// </summary>
public static class ServerDataStart
{
    /// <summary>The SQL Server target's statement.</summary>
    public const string SqlServerSql = "SELECT collection_time FROM wait_stats WHERE server_id = $1 ORDER BY collection_time ASC LIMIT 1";

    /// <summary>The PostgreSQL-target twin of <see cref="SqlServerSql"/>.</summary>
    public const string PostgresSql = "SELECT collection_time FROM pg_database_stats WHERE server_id = $1 ORDER BY collection_time ASC LIMIT 1";

    /// <summary>The hourly rollups the Top Queries grids read (#13313).</summary>
    public static IReadOnlyList<string> QueryStatsHourlyViews { get; } =
        [TimescaleSupport.QueryStatsHourlyView, TimescaleSupport.QueryStatsIntervalHourlyView, TimescaleSupport.QueryStatsIoHourlyView];

    /// <summary>The hourly rollups the Top Procedures grids read (#13313).</summary>
    public static IReadOnlyList<string> ProcedureStatsHourlyViews { get; } =
        [TimescaleSupport.ProcedureStatsHourlyView, TimescaleSupport.ProcedureStatsIntervalHourlyView, TimescaleSupport.ProcedureStatsIoHourlyView];

    /// <summary>
    /// The oldest row of one server over <paramref name="rawTable"/> (null for none) and those of <paramref name="hourlyViews"/> that
    /// <paramref name="rollups"/> has, or null when that leaves nothing to read (#13313). Each relation is one ordered read that stops at its
    /// first row. $1 server_id.
    /// </summary>
    public static string? OldestSql(string? rawTable, IEnumerable<string> hourlyViews, RollupAvailability rollups)
    {
        var arms = hourlyViews.Where(rollups.Has).Select(view => (Relation: view, Time: "bucket"));
        if (rawTable is not null)
        {
            arms = arms.Prepend((rawTable, "collection_time"));
        }

        var reads = arms.Select(a => $"(SELECT f.{a.Time} AS t FROM collect.{a.Relation} AS f WHERE f.server_id = $1 ORDER BY f.{a.Time} LIMIT 1)").ToList();
        return reads.Count == 0 ? null : $"SELECT MIN(o.t) FROM ({string.Join(" UNION ALL ", reads)}) AS o";
    }
}
