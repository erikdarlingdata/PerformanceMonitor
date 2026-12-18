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

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Reads <c>collect.pg_instance_events</c> (#12056), the control-plane events of an Aurora or RDS PostgreSQL instance, for
/// <c>get_pg_instance_events</c>. One row per event, a handful a day, so the read is a plain windowed scan on the table's
/// <c>(server_id, collection_time)</c> index with no dedupe: the ingestor drops everything at or before its watermark, so an event
/// is stored once.
///
/// <para><b>Windowed on <c>event_time</c></b>, the time AWS stamped the event, not on <c>collection_time</c>: the first run stores
/// events from before itself, and "the last day" means when it happened. The lower <c>collection_time</c> bound is true of every row
/// the window admits (an event is collected after it occurs), so it lets the planner use the index.</para>
///
/// <para><b>The page contract</b> follows the log events read: the caller's limit is a bound parameter, the tool fetches one more row
/// than it shows and observes truncation, and <c>window_total</c> counts the window under the same kind filter on the same statement.</para>
/// </summary>
public static class DarlingPgInstanceEventsReader
{
    public readonly record struct PgInstanceEventRow(
        DateTime EventTimeUtc,
        string SourceType,
        string SourceId,
        string EventKind,
        string Categories,
        string Message);

    /// <summary>The newest datapoint of one CloudWatch signal of one instance or cluster (#12056).</summary>
    public readonly record struct PgInstanceSignalRow(
        string SourceId,
        string MetricName,
        double Value,
        string Unit,
        DateTime MetricTimeUtc);

    /// <summary>The rows plus the window's event count under the same kind filter.</summary>
    public readonly record struct PgInstanceEventsPage(IReadOnlyList<PgInstanceEventRow> Rows, int WindowTotal);

    /// <summary>Events in the window, newest first. <c>$4</c> is the kind or NULL for all, <c>$5</c> the row limit.</summary>
    public const string EventsSql = """
        SELECT
            e.event_time,
            e.source_type,
            e.source_id,
            e.event_kind,
            e.categories,
            e.message,
            COUNT(*) OVER ()::int AS window_total
        FROM pg_instance_events AS e
        WHERE e.server_id = $1
        AND   e.event_time > $2
        AND   e.event_time <= $3
        AND   e.collection_time >= $2
        AND   ($4::text IS NULL OR e.event_kind = $4)
        ORDER BY e.event_time DESC, e.source_id
        LIMIT $5
        """;

    /// <summary>
    /// The newest datapoint per signal and source in the window (#12056), from <c>pg_instance_metrics</c>. The table holds a handful of
    /// rows per collection, so <c>DISTINCT ON</c> over the window is a small scan on the <c>(server_id, collection_time)</c> index. A signal
    /// that stopped publishing keeps its last datapoint here with its own <c>metric_time</c>, which the tool shows.
    /// </summary>
    public const string SignalsSql = """
        SELECT DISTINCT ON (m.source_id, m.metric_name)
            m.source_id,
            m.metric_name,
            m.metric_value,
            m.unit,
            m.metric_time
        FROM pg_instance_metrics AS m
        WHERE m.server_id = $1
        AND   m.metric_time > $2
        AND   m.metric_time <= $3
        AND   m.collection_time >= $2
        ORDER BY m.source_id, m.metric_name, m.metric_time DESC
        """;

    public static async Task<IReadOnlyList<PgInstanceSignalRow>> GetSignalsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgInstanceSignalRow>();

        await using var command = dataSource.CreateCommand(SignalsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgInstanceSignalRow(
                SourceId: reader.IsDBNull(0) ? string.Empty : reader.GetString(0),
                MetricName: reader.GetString(1),
                Value: reader.GetDouble(2),
                Unit: reader.IsDBNull(3) ? string.Empty : reader.GetString(3),
                MetricTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc)));
        }

        return rows;
    }

    public static async Task<PgInstanceEventsPage> GetEventsAsync(
        NpgsqlDataSource dataSource,
        int serverId,
        DateTime startUtc,
        DateTime endUtc,
        string? eventKind,
        int limit,
        CancellationToken cancellationToken = default)
    {
        var rows = new List<PgInstanceEventRow>();
        var windowTotal = 0;

        await using var command = dataSource.CreateCommand(EventsSql);
        command.CommandTimeout = StorageCommandDeadlines.McpReadSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(startUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(endUtc, DateTimeKind.Unspecified));
        command.Parameters.Add(new NpgsqlParameter<string?>
        {
            TypedValue = string.IsNullOrWhiteSpace(eventKind) ? null : eventKind,
            NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Text,
        });
        command.Parameters.AddWithValue(limit);

        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        while (await reader.ReadAsync(cancellationToken))
        {
            rows.Add(new PgInstanceEventRow(
                EventTimeUtc: DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                SourceType: reader.IsDBNull(1) ? string.Empty : reader.GetString(1),
                SourceId: reader.IsDBNull(2) ? string.Empty : reader.GetString(2),
                EventKind: reader.IsDBNull(3) ? "other" : reader.GetString(3),
                Categories: reader.IsDBNull(4) ? string.Empty : reader.GetString(4),
                Message: reader.IsDBNull(5) ? string.Empty : reader.GetString(5)));

            windowTotal = reader.GetInt32(6);
        }

        return new PgInstanceEventsPage(rows, windowTotal);
    }
}
