/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>
/// Reads for the system_health parse-on-read MCP tools (<see cref="DarlingMcpHealthParserTools"/>): stored event XML,
/// shredded by <see cref="SystemHealthParser"/> and filtered by <see cref="SystemHealthSignificance"/>.
/// <para>Windows are on <c>event_time</c>, not <c>collection_time</c>, with naive-UTC bounds. Severe-error
/// <c>database_id</c> resolves to the name it had then (<see cref="DatabaseNameHistory"/>).</para>
/// </summary>
internal static class DarlingSystemHealthReader
{
    /// <summary>
    /// Raw event_xml for one XE event type, newest first. $1 server_id, $2/$3 window (naive UTC), $4 event_type, $5 the
    /// <see cref="EventWindowFloor"/>: the hypertable partitions on <c>collection_time</c>, so it prunes chunks (#4229).
    /// </summary>
    public const string SystemHealthEventsByTypeSql = """
        SELECT
            event_xml
        FROM v_system_health_events
        WHERE server_id = $1
        AND   event_time > $2
        AND   event_time <= $3
        AND   event_type = ANY($4)
        AND   event_xml IS NOT NULL
        AND   collection_time >= $5
        ORDER BY event_time DESC
        """;

    /// <summary>Reads the raw event_xml blobs for one XE event type over the window (newest first).</summary>
    public static async Task<List<string>> ReadEventXmlAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, string eventType, CancellationToken cancellationToken = default)
    {
        var xmls = new List<string>();
        await using var command = postgres.CreateCommand(SystemHealthEventsByTypeSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = SystemHealthParser.StoredTypes(eventType) });
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(startUtc));
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            xmls.Add(reader.GetString(0));
        }

        return xmls;
    }

    /// <summary>
    /// The broker events of a window for <c>get_health_parser_memory_broker</c>, counting plain ones in the store (#11244)
    /// and returning XML only for events needing a full parse, the newest $7 plain SHRINKs and the oldest one. OFFSET 0
    /// stops the regex running twice per event.
    /// <para>$1 server_id, $2/$3 window (naive UTC), $4 event_type, $5 plain-event pattern, $6 notification pattern, $7
    /// count, $8 the <see cref="EventWindowFloor"/>.</para>
    /// </summary>
    public const string BrokerEventsForCountingSql = """
        WITH c AS MATERIALIZED
        (
            SELECT
                x.event_time,
                x.n,
                CASE WHEN x.n IS NULL OR x.n = 'SHRINK' THEN x.event_xml END AS event_xml
            FROM
            (
                SELECT
                    event_time,
                    CASE WHEN position('<data name="notification">' IN event_xml) > 0 AND event_xml ~ $5
                         THEN substring(event_xml FROM $6) END AS n,
                    event_xml
                FROM v_system_health_events
                WHERE server_id = $1
                AND   event_time > $2
                AND   event_time <= $3
                AND   event_type = $4
                AND   event_xml IS NOT NULL
                AND   collection_time >= $8
                OFFSET 0
            ) AS x
        ),
        s AS
        (
            SELECT
                n,
                event_time,
                event_xml,
                CASE WHEN n = 'SHRINK' THEN row_number() OVER (PARTITION BY n ORDER BY event_time DESC) END AS newest,
                CASE WHEN n = 'SHRINK' THEN row_number() OVER (PARTITION BY n ORDER BY event_time ASC) END AS oldest
            FROM c
            WHERE n IS NULL
            OR    n = 'SHRINK'
        )
        SELECT n, COUNT(*) AS events, NULL::text AS event_xml, NULL::timestamp AS event_time, NULL::boolean AS is_plain_shrink
        FROM c
        WHERE n IS NOT NULL
        GROUP BY n
        UNION ALL
        SELECT NULL, NULL, event_xml, event_time, n IS NOT NULL
        FROM s
        WHERE n IS NULL
        OR    newest <= $7
        OR    oldest = 1
        ORDER BY event_time DESC NULLS LAST
        """;

    /// <summary>
    /// The pattern <see cref="SystemHealthSignificance.PlainBrokerEventPattern"/> as the store's regular expressions spell it: its end-of-text
    /// escape is <c>\Z</c>, not the <c>\z</c> the shared constant (an RE2 and .NET spelling) uses.
    /// </summary>
    public static readonly string PlainBrokerEventPatternForPostgres = SystemHealthSignificance.PlainBrokerEventPattern.Replace("\\z", "\\Z", StringComparison.Ordinal);

    /// <summary>Runs <see cref="BrokerEventsForCountingSql"/>: the count of the plain broker events by notification value and the XML to shred.</summary>
    public static async Task<(List<(string Notification, int Events)> Counted, List<(string Xml, bool IsPlainShrink)> Xmls)> ReadBrokerEventsForCountingAsync(
        NpgsqlDataSource postgres, int serverId, DateTime startUtc, DateTime endUtc, int limit, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(BrokerEventsForCountingSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        DarlingMcpReadParameters.AddText(command, SystemHealthParser.MemoryBrokerEvent);
        DarlingMcpReadParameters.AddText(command, PlainBrokerEventPatternForPostgres);
        DarlingMcpReadParameters.AddText(command, SystemHealthSignificance.PlainBrokerNotificationPattern);
        command.Parameters.Add(new NpgsqlParameter<long> { TypedValue = limit });
        DarlingMcpReadParameters.AddTimestamp(command, EventWindowFloor.For(startUtc));

        var counted = new List<(string Notification, int Events)>();
        var xmls = new List<(string Xml, bool IsPlainShrink)>();
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            if (reader.IsDBNull(2))
                counted.Add((reader.GetString(0), (int)reader.GetInt64(1)));
            else
                xmls.Add((reader.GetString(2), reader.GetBoolean(4)));
        }

        return (counted, xmls);
    }

    /// <summary>
    /// The newest capture of ANY event for this server, the source witness so a dead session does not read as a quiet
    /// window (#3541). Reads the events view, not <c>collection_log</c>, which records SUCCESS for an empty read (#2484).
    /// <para>$1 server_id.</para>
    /// </summary>
    public const string LastCaptureSql = """
        SELECT MAX(collection_time)
        FROM v_system_health_events
        WHERE server_id = $1
        AND   event_xml IS NOT NULL
        """;

    /// <summary>
    /// The newest capture of ONE event type, run only when a window had none: it tells a quiet window from a category that
    /// never fired while the session was read (#2484).
    /// <para>$1 server_id, $2 event_type.</para>
    /// </summary>
    public const string LastCaptureOfTypeSql = """
        SELECT MAX(collection_time)
        FROM v_system_health_events
        WHERE server_id = $1
        AND   event_type = ANY($2)
        AND   event_xml IS NOT NULL
        """;

    /// <summary>
    /// #6441: the note the collector's NEWEST run left, when that run succeeded (NULL otherwise). A truncated ring buffer is recorded only
    /// there (<see cref="RingBufferTruncationNote"/>). One backward step down <c>idx_collection_log_watermark</c>.
    /// <para>$1 server_id, $2 collector_name.</para>
    /// </summary>
    public const string LatestRunNoteSql = """
        SELECT CASE WHEN status = 'SUCCESS' THEN error_message END
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>
    /// #6827: candidate truncated runs for a window [$3, $4]: those inside it plus the first SUCCESS run after $4, since
    /// hidden events can fall in the last minutes. The regex only pre-filters:
    /// <see cref="RingBufferTruncationNote.TruncatedStretch.FromRuns"/> decides.
    /// <para>$1 server_id, $2 collector_name, $3 window start, $4 window end.</para>
    /// </summary>
    public const string TruncatedRunsInWindowSql = $$"""
        SELECT collection_time,
               error_message
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   collection_time >= $3
        AND   collection_time <= COALESCE(
              (
                  SELECT MIN(a.collection_time)
                  FROM v_collection_log AS a
                  WHERE a.server_id = $1
                  AND   a.collector_name = $2
                  AND   a.collection_time > $4
                  AND   a.status = 'SUCCESS'
              ), $4)
        AND   status = 'SUCCESS'
        AND   error_message ~ '{{RingBufferTruncationNote.TruncatedLabel}}=0*[1-9]'
        ORDER BY collection_time
        """;

    /// <summary>Runs <see cref="TruncatedRunsInWindowSql"/>: null when no run that read the window logged a truncated ring buffer.</summary>
    public static async Task<RingBufferTruncationNote.TruncatedStretch?> GetTruncatedRunsInWindowAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(TruncatedRunsInWindowSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, collectorName);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var runs = new List<(DateTime CollectionTime, string? Note)>();
        while (await reader.ReadAsync(cancellationToken))
            runs.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        return RingBufferTruncationNote.TruncatedStretch.FromRuns(runs);
    }

    /// <summary>
    /// #8146: the candidate ring-buffer-loss runs of the collector that read a window [$3, $4], oldest first, by the window rule of
    /// <see cref="TruncatedRunsInWindowSql"/> (the loss a run measures is the span BEFORE it ran). The regex is only a pre-filter on the
    /// <see cref="RingBufferLossNote"/> labels, so <see cref="RingBufferLossNote.LossWindow.FromRuns"/> decides every returned row.
    /// <para>$1 server_id, $2 collector_name, $3 window start, $4 window end.</para>
    /// </summary>
    public const string LossRunsInWindowSql = $$"""
        SELECT collection_time,
               error_message
        FROM v_collection_log
        WHERE server_id = $1
        AND   collector_name = $2
        AND   collection_time >= $3
        AND   collection_time <= COALESCE(
              (
                  SELECT MIN(a.collection_time)
                  FROM v_collection_log AS a
                  WHERE a.server_id = $1
                  AND   a.collector_name = $2
                  AND   a.collection_time > $4
                  AND   a.status = 'SUCCESS'
              ), $4)
        AND   status = 'SUCCESS'
        AND   error_message ~ '({{RingBufferLossNote.EvictedLabel}}|{{RingBufferLossNote.DroppedLabel}}|{{RingBufferLossNote.UnknownLabel}})=0*[1-9]'
        ORDER BY collection_time
        """;

    /// <summary>Runs <see cref="LossRunsInWindowSql"/>: null when no run that read the window logged lost events.</summary>
    public static async Task<RingBufferLossNote.LossWindow?> GetLossRunsInWindowAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, DateTime startUtc, DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LossRunsInWindowSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, collectorName);
        DarlingMcpReadParameters.AddTimestamp(command, startUtc);
        DarlingMcpReadParameters.AddTimestamp(command, endUtc);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        var runs = new List<(DateTime CollectionTime, string? Note)>();
        while (await reader.ReadAsync(cancellationToken))
            runs.Add((reader.GetDateTime(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        return RingBufferLossNote.LossWindow.FromRuns(runs);
    }

    /// <summary>Runs <see cref="LatestRunNoteSql"/>: null when the collector never ran or its newest run left no note.</summary>
    public static async Task<string?> GetLatestRunNoteAsync(
        NpgsqlDataSource postgres, int serverId, string collectorName, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(LatestRunNoteSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        DarlingMcpReadParameters.AddText(command, collectorName);
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>Runs <see cref="LastCaptureSql"/>: null when no system_health event of any type has ever
    /// been stored for the server.</summary>
    public static Task<DateTime?> GetLastCaptureAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
        => ReadNullableTimestampAsync(postgres, LastCaptureSql, serverId, eventTypes: null, cancellationToken);

    /// <summary>
    /// The host platform of the newest <c>server_properties</c> row that carries one (#7416): the stored fact that says whether this is SQL
    /// Server on Linux, where the system_health SYSTEM CPU figure cannot be known. $1 server_id.
    /// </summary>
    public const string HostOsVersionSql = """
        SELECT host_os_version
        FROM server_properties
        WHERE server_id = $1
        AND   host_os_version IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>Runs <see cref="HostOsVersionSql"/>: null when the server has never stored a host platform.</summary>
    public static async Task<string?> GetHostOsVersionAsync(
        NpgsqlDataSource postgres, int serverId, CancellationToken cancellationToken = default)
    {
        await using var command = postgres.CreateCommand(HostOsVersionSql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        return await command.ExecuteScalarAsync(cancellationToken) as string;
    }

    /// <summary>Runs <see cref="LastCaptureOfTypeSql"/>: null when no event of <paramref name="eventType"/>
    /// has ever been stored for the server.</summary>
    public static Task<DateTime?> GetLastCaptureOfTypeAsync(
        NpgsqlDataSource postgres, int serverId, string eventType, CancellationToken cancellationToken = default)
        => ReadNullableTimestampAsync(postgres, LastCaptureOfTypeSql, serverId, SystemHealthParser.StoredTypes(eventType), cancellationToken);

    private static async Task<DateTime?> ReadNullableTimestampAsync(
        NpgsqlDataSource postgres, string sql, int serverId, string[]? eventTypes, CancellationToken cancellationToken)
    {
        await using var command = postgres.CreateCommand(sql);
        command.CommandTimeout = McpCommandDeadlines.ReadSeconds;
        DarlingMcpReadParameters.AddInt(command, serverId);
        if (eventTypes is not null)
            command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = eventTypes });
        /* MAX over zero rows is one row holding SQL NULL, which Npgsql surfaces as DBNull — the aggregate
           never returns no rows, so the null check is on the value rather than on the row. */
        var value = await command.ExecuteScalarAsync(cancellationToken);
        return value is DateTime stamp ? stamp : null;
    }
}
