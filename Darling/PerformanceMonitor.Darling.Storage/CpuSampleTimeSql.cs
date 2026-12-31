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
/// stores up to 256 minutes of samples, so <c>collection_time</c> only prunes chunks.
/// <para>The monitored server's clock is not trusted. A collection's newest sample is at most about a minute old, so the distance from
/// it to <c>collection_time</c> is the clock's error plus its UTC offset. A distance within <see cref="NewestSampleToleranceSeconds"/>
/// of a whole quarter hour is taken out as that quarter hour, which keeps a right clock's stamps exact. Any other is taken out whole.</para>
/// <para>Azure SQL Database (engine edition 5) keeps its stamps: <c>end_time</c> is the platform's own UTC, and its newest row can be late.</para>
/// </summary>
public static class CpuSampleTimeSql
{
    /// <summary>How long after a window's end a collection can still store samples of that window. After an outage the
    /// collector stores up to 256 one-minute ring buffer records, or the hour <c>sys.dm_db_resource_stats</c> keeps.</summary>
    public static readonly TimeSpan LongestCatchup = TimeSpan.FromHours(5);

    /// <summary>How far a collection's newest sample may be from <c>collection_time</c> and still be a right clock's.
    /// A stamp can be this far after its own <c>collection_time</c>, so the read starts this long before the window.</summary>
    public const int NewestSampleToleranceSeconds = 120;

    /// <summary>Two ring buffer samples this close are one record stored twice: records are a minute apart, and a stored stamp drifts by
    /// seconds between two reads. An Azure SQL Database stamp is exact, so there only the same stamp is a copy.</summary>
    public const int StoredCopySeconds = 20;

    /// <summary>The longest range of a composed panel that reads <see cref="PanelRows"/>.</summary>
    public static readonly TimeSpan LongestPanelRange = TimeSpan.FromDays(7);

    /// <summary>The time a stamp was measured at, from <c>stamped.stamp</c> and <c>stamped.ahead</c>.</summary>
    private static string PlacedTime(string engineEdition) => string.Create(CultureInfo.InvariantCulture, $"""
        stamped.stamp - make_interval(secs => CASE
                    WHEN {engineEdition} = 5 THEN 0
                    WHEN ABS(stamped.ahead - 900 * ROUND(stamped.ahead / 900)) <= {NewestSampleToleranceSeconds} THEN 900 * ROUND(stamped.ahead / 900)
                    ELSE stamped.ahead
                END)
        """);

    /// <summary>A stamp, and how far its collection's newest stamp is ahead of <c>collection_time</c>, over the window <c>batch</c>.</summary>
    private const string StampColumns = """
        COALESCE(sample_time_utc, sample_time) AS stamp,
                    EXTRACT(EPOCH FROM (
                        CASE WHEN sample_time_utc IS NULL THEN MAX(sample_time) OVER batch ELSE MAX(sample_time_utc) OVER batch END
                            - collection_time))::double precision AS ahead
        """;

    /// <summary>The rows of a composed panel (#13879): every server's samples in <c>[start, end]</c>, a stored copy left out, with the time
    /// each was measured at as <c>collection_time</c>.</summary>
    /// <param name="start">The window start's placeholder.</param>
    /// <param name="end">The window end's placeholder.</param>
    /// <param name="serverScope">A predicate on the stored row under the alias <c>f</c>, or null for every server.</param>
    public static string PanelRows(string start, string end, string? serverScope) => string.Create(CultureInfo.InvariantCulture, $"""
        (
            SELECT spaced.server_id, spaced.server_name, spaced.measured_at AS collection_time,
                spaced.sqlserver_cpu_utilization, spaced.other_process_cpu_utilization
            FROM
            (
                SELECT placed.*,
                    placed.measured_at - LAG(placed.measured_at) OVER (PARTITION BY placed.server_id ORDER BY placed.measured_at, placed.stored_at) AS since_previous
                FROM
                (
                    SELECT stamped.server_id, stamped.server_name, stamped.stored_at, reg.sql_engine_edition,
                        {PlacedTime("reg.sql_engine_edition")} AS measured_at,
                        stamped.sqlserver_cpu_utilization, stamped.other_process_cpu_utilization
                    FROM
                    (
                        SELECT f.server_id, f.server_name, f.collection_time AS stored_at,
                            {StampColumns},
                            f.sqlserver_cpu_utilization, f.other_process_cpu_utilization
                        FROM collect.cpu_utilization_stats AS f
                        WHERE f.collection_time >= {start}::timestamp - INTERVAL '{NewestSampleToleranceSeconds} seconds'
                        AND   f.collection_time <= {end}::timestamp + INTERVAL '{LongestCatchup.TotalHours} hours'{(serverScope is null ? "" : $"\n                        AND   {serverScope}")}
                        WINDOW batch AS (PARTITION BY f.server_id, f.collection_time)
                    ) AS stamped
                    LEFT JOIN collect.servers AS reg ON reg.server_id = stamped.server_id
                    OFFSET 0 /* the measured time is worked out once per row, not at every use */
                ) AS placed
                WHERE placed.measured_at >= {start}
                AND   placed.measured_at <= {end}
            ) AS spaced
            WHERE spaced.since_previous IS NULL
            OR    spaced.since_previous > INTERVAL '1 second' * (CASE WHEN spaced.sql_engine_edition = 5 THEN 0 ELSE {StoredCopySeconds} END)
        )
        """);

    /// <summary>The samples in <c>(start, end]</c>: <c>sample_time</c> in naive UTC and the two CPU columns. $1 is the server_id.</summary>
    /// <param name="start">The window start's placeholder.</param>
    /// <param name="end">The window end's placeholder.</param>
    public static string Samples(string start, string end) => string.Create(CultureInfo.InvariantCulture, $"""
        SELECT placed.sample_time, placed.sqlserver_cpu_utilization, placed.other_process_cpu_utilization
        FROM
        (
            SELECT
                {PlacedTime("(SELECT s.sql_engine_edition FROM servers AS s WHERE s.server_id = $1)")} AS sample_time,
                stamped.sqlserver_cpu_utilization,
                stamped.other_process_cpu_utilization
            FROM
            (
                SELECT
                    {StampColumns},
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
