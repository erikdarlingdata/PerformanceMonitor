/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The rows of <c>cpu_utilization_stats</c> that were measured in a window, each at the time it was measured (#13535). One collection
/// stores up to an hour of samples, so <c>collection_time</c> only prunes chunks.
/// <para>The monitored server's clock is not trusted. A collection's newest sample is at most about a minute old, so the distance from
/// it to <c>collection_time</c> is the clock's error plus its UTC offset. A distance within <see cref="NewestSampleToleranceSeconds"/>
/// of a whole quarter hour is taken out as that quarter hour, which keeps a right clock's stamps exact. Any other is taken out whole.</para>
/// <para>Azure SQL Database (engine edition 5) keeps its stamps: <c>end_time</c> is the platform's own UTC, and its newest row can be late.</para>
/// </summary>
public static class CpuSampleTimeSql
{
    /// <summary>How long after a window's end a collection can still store samples of that window. The collector stores the newest 60
    /// ring buffer records, or the hour <c>sys.dm_db_resource_stats</c> keeps.</summary>
    public static readonly TimeSpan LongestCatchup = TimeSpan.FromHours(4);

    /// <summary>How far a collection's newest sample may be from <c>collection_time</c> and still be a right clock's.
    /// A stamp can be this far after its own <c>collection_time</c>, so the read starts this long before the window.</summary>
    public const int NewestSampleToleranceSeconds = 120;

    /// <summary>The samples in <c>(start, end]</c>: <c>sample_time</c> in naive UTC and the two CPU columns. $1 is the server_id.</summary>
    /// <param name="start">The window start's placeholder.</param>
    /// <param name="end">The window end's placeholder.</param>
    public static string Samples(string start, string end) => string.Create(CultureInfo.InvariantCulture, $"""
        SELECT placed.sample_time, placed.sqlserver_cpu_utilization, placed.other_process_cpu_utilization
        FROM
        (
            SELECT
                stamped.stamp - INTERVAL '1 second' * (CASE
                    WHEN (SELECT s.sql_engine_edition FROM servers AS s WHERE s.server_id = $1) = 5 THEN 0
                    WHEN ABS(stamped.ahead - 900 * ROUND(stamped.ahead / 900)) <= {NewestSampleToleranceSeconds} THEN 900 * ROUND(stamped.ahead / 900)
                    ELSE stamped.ahead
                END)::double precision AS sample_time,
                stamped.sqlserver_cpu_utilization,
                stamped.other_process_cpu_utilization
            FROM
            (
                SELECT
                    COALESCE(sample_time_utc, sample_time) AS stamp,
                    EXTRACT(EPOCH FROM (
                        CASE WHEN sample_time_utc IS NULL THEN MAX(sample_time) OVER batch ELSE MAX(sample_time_utc) OVER batch END
                            - collection_time)) AS ahead,
                    sqlserver_cpu_utilization,
                    other_process_cpu_utilization
                FROM cpu_utilization_stats
                WHERE server_id = $1
                AND   collection_time > {start} - INTERVAL '{NewestSampleToleranceSeconds} seconds'
                AND   collection_time <= {end} + INTERVAL '{LongestCatchup.TotalHours} hours'
                WINDOW batch AS (PARTITION BY server_id, collection_time)
            ) AS stamped
        ) AS placed
        WHERE placed.sample_time > {start}
        AND   placed.sample_time <= {end}
        """);
}
