/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data.Common;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.Baselines;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Service-side read for the <c>get_default_trace_events</c> MCP tool: stored Default Trace events, windowed on <c>event_time</c>
/// (the trace StartTime). Reads the base <c>default_trace_events</c> table, which has no <c>v_*</c> view. The SQL is a public const
/// so Darling.Tests can pin it without a live Postgres.
///
/// <para>The stored <c>event_time</c> is the monitored server's LOCAL wall clock (the .trc files store local time). Storing it raw
/// keeps the collector's dedup watermark exact, and <c>CollectorTimestampFrameTests</c> pins that. This read converts to naive UTC
/// with the server's <see cref="ServerClock"/> (<see cref="DarlingServerClockReader"/>), as the viewer and Lite do (#4766, #4793),
/// so the event lines up with <c>collection_time</c>, the XE <c>event_time</c> columns and the tool's <c>as_of</c>. The zone keeps an
/// event from before a daylight saving change from coming back an hour off. A server with no collected offset reads as UTC.</para>
/// </summary>
internal static class DarlingDefaultTraceReader
{
    /// <summary>One stored Default Trace event row (the fields the MCP tool surfaces + gates on). The event
    /// time is naive UTC: the read converts the stored server-local StartTime, so it shares the frame of every
    /// other timestamp the MCP surface returns.</summary>
    public sealed record DefaultTraceEventRow(
        DateTime? EventTimeUtc,
        string? EventName,
        int? EventClass,
        int? Spid,
        string? DatabaseName,
        string? LoginName,
        string? HostName,
        string? ApplicationName,
        string? ObjectName,
        string? Filename,
        string? TextData,
        int? ErrorNumber,
        int? Severity,
        long? DurationUs,
        long? IntegerData);

    /// <summary>
    /// Stored Default Trace events for the window, newest first. Windows on <c>event_time</c> (the trace StartTime), not
    /// collection_time. The stored server-LOCAL <c>event_time</c> comes back raw as <c>event_time_local</c> and
    /// <see cref="ReadEventRowsAsync"/> converts it to naive UTC. $1 server_id, $2/$3 window (naive UTC).
    ///
    /// <para>The SQL window is only a PRE-FILTER: it subtracts the newest collected offset and widens each bound by an hour, because the
    /// offset in force when an event happened can differ by an hour across a daylight saving change (#4793). Rows outside the real window
    /// are dropped in C#. No <c>event_time</c> index exists to forfeit: the table is indexed on <c>(server_id, collection_time)</c>.</para>
    ///
    /// <para>$4 is the <see cref="EventWindowFloor"/> for $2, bound on <c>collection_time</c> so the planner can exclude hypertable chunks
    /// (#4229). The real UTC event time is always at or before <c>collection_time</c>, so the floor cannot drop a qualifying row.</para>
    ///
    /// <para>#5245: $5 is the chosen databases as ONE <c>text[]</c> (NULL for every database): <c>database_name = ANY($5)</c>. An event
    /// with no database name is not in any chosen database. #10378: $6 is the databases left out, <c>database_name &lt;&gt; ALL($6)</c>,
    /// and an event with no database name stays under an exclusion (<see cref="DatabaseFilter.ExcludeClause(string, int)"/>).</para>
    /// </summary>
    public const string EventsByWindowSql = """
        WITH svr AS (
            SELECT COALESCE((
                SELECT sp.utc_offset_minutes
                FROM server_properties AS sp
                WHERE sp.server_id = $1
                AND   sp.utc_offset_minutes IS NOT NULL
                ORDER BY sp.collection_time DESC
                LIMIT 1), 0) AS offset_minutes
        )
        SELECT
            dte.event_time AS event_time_local,
            dte.event_name,
            dte.event_class,
            dte.spid,
            dte.database_name,
            dte.login_name,
            dte.host_name,
            dte.application_name,
            dte.object_name,
            dte.filename,
            dte.text_data,
            dte.error_number,
            dte.severity,
            dte.duration_us,
            dte.integer_data,
            dte.event_sequence
        FROM default_trace_events AS dte, svr
        WHERE dte.server_id = $1
        AND   dte.event_time - make_interval(mins => svr.offset_minutes) >= $2 - interval '1 hour'
        AND   dte.event_time - make_interval(mins => svr.offset_minutes) <= $3 + interval '1 hour'
        AND   dte.collection_time >= $4
        AND   ($5::text[] IS NULL OR dte.database_name = ANY($5))
        AND   ($6::text[] IS NULL OR dte.database_name IS NULL OR dte.database_name <> ALL($6))
        ORDER BY event_time_local DESC
        """;

    /// <summary>Reads the stored Default Trace event rows over the window (newest first), for every database.</summary>
    public static Task<List<DefaultTraceEventRow>> ReadEventsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken = default) =>
        ReadEventsAsync(postgres, serverId, startUtc, endUtc, DatabaseFilter.All, cancellationToken);

    /// <summary>
    /// The same read over a SET of databases (#5245): <see cref="DatabaseFilter.All"/> is every database, and the
    /// names are bound once as the <c>text[]</c> <see cref="EventsByWindowSql"/> reads as <c>$5</c>.
    /// </summary>
    public static async Task<List<DefaultTraceEventRow>> ReadEventsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        var clock = await DarlingServerClockReader.ReadAsync(postgres, serverId, cancellationToken);

        await using var command = postgres.CreateCommand(EventsByWindowSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(startUtc));
        command.Parameters.Add(databases.Parameter());
        /* #10378: $6, the databases this read leaves out (NULL = none), as #7725 binds it for the other readers. */
        command.Parameters.Add(databases.ExcludeParameter());
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        return await ReadEventRowsAsync(reader, clock, startUtc, endUtc, cancellationToken);
    }

    /// <summary>
    /// #10366: sub-second tempdb auto-grows the collector's per-cycle cap dropped over the window, summed from
    /// <c>tempdb_autogrows_dropped</c>. Zero when the selection does not reach tempdb. See <see cref="TempDbAutoGrowsDropped.Sql"/>.
    /// </summary>
    public static async Task<long> ReadTempDbAutoGrowsDroppedAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, DatabaseFilter databases, CancellationToken cancellationToken = default)
    {
        if (!TempDbAutoGrowsDropped.CoversTempDb(databases.Names, databases.ExcludedNames))
        {
            return 0;
        }

        await using var command = postgres.CreateCommand(TempDbAutoGrowsDropped.Sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddWindow(command, serverId, startUtc, endUtc);
        var notes = new List<string?>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            notes.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
        }

        return TempDbAutoGrowsDropped.Sum(notes);
    }

    /// <summary>
    /// Maps <see cref="EventsByWindowSql"/>'s result set. The event time arrives server-local and leaves as naive UTC via
    /// <paramref name="clock"/>. Rows outside [<paramref name="startUtc"/>, <paramref name="endUtc"/>] once converted are dropped here,
    /// and so is an event with no time. Newest first by a STABLE sort (#4793).
    /// </summary>
    internal static async Task<List<DefaultTraceEventRow>> ReadEventRowsAsync(
        DbDataReader reader, ServerClock clock, DateTime startUtc, DateTime endUtc, CancellationToken cancellationToken)
    {
        var rows = new List<DefaultTraceEventRow>();
        var seen = new HashSet<(DefaultTraceEventRow Row, long? EventSequence)>();

        while (await reader.ReadAsync(cancellationToken))
        {
            var eventTimeUtc = reader.IsDBNull(0) ? (DateTime?)null : clock.ToUtc(reader.GetDateTime(0));
            if (eventTimeUtc is not { } utc || utc <= startUtc || utc > endUtc)
            {
                continue;
            }

            var row = new DefaultTraceEventRow(
                eventTimeUtc,
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetInt32(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.IsDBNull(5) ? null : reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.IsDBNull(7) ? null : reader.GetString(7),
                reader.IsDBNull(8) ? null : reader.GetString(8),
                reader.IsDBNull(9) ? null : reader.GetString(9),
                reader.IsDBNull(10) ? null : reader.GetString(10),
                reader.IsDBNull(11) ? null : reader.GetInt32(11),
                reader.IsDBNull(12) ? null : reader.GetInt32(12),
                reader.IsDBNull(13) ? null : reader.GetInt64(13),
                reader.IsDBNull(14) ? null : reader.GetInt64(14));

            /* #5644 W6: a stored COPY of one event repeats the row and its event_sequence, so the first of each in
               reader order is kept. Two real events with identical columns (the same DBCC or audit event from one spid
               in one 3.33 ms tick) carry different event_sequence values, so both stay. A row stored before the
               column existed has a NULL sequence and keeps the column-only key. The viewer and Lite key the same
               way. */
            if (seen.Add((row, reader.IsDBNull(15) ? (long?)null : reader.GetInt64(15))))
            {
                rows.Add(row);
            }
        }

        /* OrderByDescending is a stable sort (List.Sort is not), so ties keep the reader's order. */
        /* #5644 W6: the store holds rows that are the same event twice (an older build kept both the Begin and the
           Commit of every DDL, and re-stored an event whose datetime StartTime did not round-trip through the
           watermark parameter). The loop above dropped the copies, keeping the first of each in reader order, so they stop
           filling the page limit. */
        return rows.OrderByDescending(static r => r.EventTimeUtc).ToList();
    }
}
